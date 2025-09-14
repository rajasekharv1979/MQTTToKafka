package com.mqtttokafka.mqtt;

import com.mqtttokafka.config.ApplicationConfig;
import com.mqtttokafka.kafka.KafkaProducerPool;
import org.eclipse.paho.client.mqttv3.*;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * High-performance MQTT Client Service with automatic reconnection and error handling
 */
@Service
public class MqttClientService implements MqttCallback {
    
    private static final Logger logger = LoggerFactory.getLogger(MqttClientService.class);
    
    @Autowired
    private ApplicationConfig config;
    
    @Autowired
    private KafkaProducerPool kafkaProducerPool;
    
    private MqttClient mqttClient;
    private ScheduledExecutorService reconnectScheduler;
    private volatile boolean isConnected = false;
    private final Object connectionLock = new Object();
    
    @PostConstruct
    public void initialize() {
        this.reconnectScheduler = Executors.newSingleThreadScheduledExecutor();
        connectToMqtt();
    }
    
    /**
     * Connect to MQTT broker with optimized settings
     */
    private void connectToMqtt() {
        try {
            ApplicationConfig.MqttConfig mqttConfig = config.getMqtt();
            
            // Create MQTT client with memory persistence for better performance
            String brokerUrl = String.format("tcp://%s:%d", mqttConfig.getHost(), mqttConfig.getPort());
            mqttClient = new MqttClient(brokerUrl, mqttConfig.getClientId(), new MemoryPersistence());
            
            // Set callback
            mqttClient.setCallback(this);
            
            // Create connection options with optimizations
            MqttConnectOptions options = createConnectionOptions();
            
            // Connect to broker
            mqttClient.connect(options);
            isConnected = true;
            
            // Subscribe to topic
            mqttClient.subscribe(mqttConfig.getTopic(), 1); // QoS 1 for reliability
            
            logger.info("MQTT Connection Established to {}:{}", mqttConfig.getHost(), mqttConfig.getPort());
            
        } catch (MqttException e) {
            logger.error("Error connecting to MQTT Host: {}:{} - {}", 
                config.getMqtt().getHost(), config.getMqtt().getPort(), e.getMessage());
            
            // Frame error message
            frameError("SYSTEM", "SYSTEM", "70001", 
                String.format("MqttHost: %s, MqttPort: %s", config.getMqtt().getHost(), config.getMqtt().getPort()));
            
            // Schedule reconnection
            scheduleReconnection();
        }
    }
    
    /**
     * Create optimized MQTT connection options
     */
    private MqttConnectOptions createConnectionOptions() {
        MqttConnectOptions options = new MqttConnectOptions();
        
        // Performance optimizations
        options.setCleanSession(true);
        options.setAutomaticReconnect(true);
        options.setConnectionTimeout(30);
        options.setKeepAliveInterval(60);
        options.setMaxInflight(100);
        
        // Set will message for connection monitoring
        options.setWill("system/status", "DISCONNECTED".getBytes(), 1, true);
        
        return options;
    }
    
    /**
     * Schedule reconnection attempt
     */
    private void scheduleReconnection() {
        reconnectScheduler.schedule(() -> {
            synchronized (connectionLock) {
                if (!isConnected) {
                    logger.info("Attempting to reconnect to MQTT broker...");
                    connectToMqtt();
                }
            }
        }, 5, TimeUnit.SECONDS);
    }
    
    /**
     * MQTT connection lost callback
     */
    @Override
    public void connectionLost(Throwable cause) {
        logger.error("Disconnected from MQTT broker: {}", cause != null ? cause.getMessage() : "Unknown reason");
        isConnected = false;
        
        // Frame error message
        frameError("SYSTEM", "SYSTEM", "70002", 
            String.format("MqttHost: %s, MqttPort: %s", config.getMqtt().getHost(), config.getMqtt().getPort()));
        
        // Schedule reconnection
        scheduleReconnection();
    }
    
    /**
     * MQTT message received callback
     */
    @Override
    public void messageArrived(String topic, MqttMessage message) throws Exception {
        try {
            byte[] payload = message.getPayload();
            logger.info("Received MQTT Message {} from Topic: {}", new String(payload), topic);
            
            // Publish to Kafka asynchronously
            CompletableFuture<Void> future = kafkaProducerPool.sendAsync(
                config.getKafkaPublish().getTopic(), 
                payload, 
                "RAW DATA"
            ).thenAccept(metadata -> {
                logger.info("Published KAFKA Message: {} to Topic: {}", 
                    new String(payload), config.getKafkaPublish().getTopic());
            }).exceptionally(throwable -> {
                logger.error("Error publishing message to KAFKA: {}", throwable.getMessage());
                return null;
            });
            
        } catch (Exception e) {
            logger.error("Error processing MQTT message from Topic {}: {}", topic, e.getMessage(), e);
        }
    }
    
    /**
     * MQTT delivery complete callback
     */
    @Override
    public void deliveryComplete(IMqttDeliveryToken token) {
        // This is called when a message has been delivered to the server
        // For our use case, we don't need to handle this
    }
    
    /**
     * Frame error message and send to Kafka
     */
    private void frameError(String deviceId, String rtuId, String code, String errorDetails) {
        try {
            // Create error message structure
            ErrorMessage errorMessage = new ErrorMessage();
            errorMessage.setId(deviceId);
            errorMessage.setRtu(rtuId);
            errorMessage.setCode(code);
            errorMessage.setDt(getCurrentTimestamp());
            errorMessage.setReceivedDt(getCurrentTimestamp());
            errorMessage.setTransmissionDt(getCurrentTimestamp());
            errorMessage.setPacketType("ERROR");
            errorMessage.setPacketId("");
            errorMessage.setCategoryId(null);
            
            // Convert to JSON and send to Kafka
            String errorJson = convertToJson(errorMessage);
            kafkaProducerPool.sendAsync(config.getError().getTopic(), errorJson.getBytes(), "Error Data");
            
        } catch (Exception e) {
            logger.error("Error framing error message: {}", e.getMessage(), e);
        }
    }
    
    /**
     * Get current timestamp with IST timezone
     */
    private String getCurrentTimestamp() {
        return java.time.LocalDateTime.now().toString() + config.getIstTime();
    }
    
    /**
     * Convert object to JSON (simplified implementation)
     */
    private String convertToJson(Object obj) {
        // In a real implementation, you would use Jackson or Gson
        // For now, return a simple JSON string
        return "{\"id\":\"" + ((ErrorMessage) obj).getId() + "\",\"code\":\"" + ((ErrorMessage) obj).getCode() + "\"}";
    }
    
    /**
     * Check if MQTT client is connected
     */
    public boolean isConnected() {
        return isConnected && mqttClient != null && mqttClient.isConnected();
    }
    
    /**
     * Get connection status
     */
    public String getConnectionStatus() {
        return isConnected() ? "CONNECTED" : "DISCONNECTED";
    }
    
    @PreDestroy
    public void cleanup() {
        try {
            if (mqttClient != null && mqttClient.isConnected()) {
                mqttClient.disconnect();
                mqttClient.close();
            }
            if (reconnectScheduler != null) {
                reconnectScheduler.shutdown();
            }
            logger.info("MQTT Client Service cleaned up successfully");
        } catch (Exception e) {
            logger.error("Error during MQTT cleanup: {}", e.getMessage(), e);
        }
    }
    
    /**
     * Simple error message class
     */
    private static class ErrorMessage {
        private String id, rtu, code, dt, receivedDt, transmissionDt, packetType, packetId, categoryId;
        
        // Getters and setters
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
    }
}
