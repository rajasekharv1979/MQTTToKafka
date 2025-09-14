package com.mqtttokafka.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * High-performance Kafka Producer Pool with connection pooling and async processing
 */
@Component
public class KafkaProducerPool {
    
    private static final Logger logger = LoggerFactory.getLogger(KafkaProducerPool.class);
    
    private final KafkaProducer<String, byte[]>[] producers;
    private final AtomicInteger currentProducerIndex = new AtomicInteger(0);
    private final ExecutorService executorService;
    private final int poolSize;
    
    /**
     * Constructor for Kafka Producer Pool
     * @param bootstrapServers Kafka bootstrap servers
     * @param clientId Kafka client ID
     * @param poolSize Number of producers in the pool
     */
    @SuppressWarnings("unchecked")
    public KafkaProducerPool(String bootstrapServers, String clientId, int poolSize) {
        this.poolSize = poolSize;
        this.producers = new KafkaProducer[poolSize];
        this.executorService = Executors.newFixedThreadPool(poolSize * 2);
        
        // Initialize producer pool with optimized settings
        for (int i = 0; i < poolSize; i++) {
            Properties props = createProducerProperties(bootstrapServers, clientId + "-" + i);
            this.producers[i] = new KafkaProducer<>(props);
        }
        
        logger.info("Initialized Kafka Producer Pool with {} producers", poolSize);
    }
    
    /**
     * Create optimized producer properties for high performance
     */
    private Properties createProducerProperties(String bootstrapServers, String clientId) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.ByteArraySerializer");
        
        // Performance optimizations
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384); // 16KB batch size
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5); // Wait up to 5ms for batching
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy"); // Snappy compression
        props.put(ProducerConfig.ACKS_CONFIG, "1"); // Fast acknowledgment
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 100);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432); // 32MB buffer
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        
        return props;
    }
    
    /**
     * Get next producer using round-robin strategy
     */
    private KafkaProducer<String, byte[]> getNextProducer() {
        int index = currentProducerIndex.getAndIncrement() % poolSize;
        return producers[index];
    }
    
    /**
     * Send message asynchronously to Kafka topic
     * @param topic Kafka topic
     * @param message Message bytes
     * @param messageType Type of message for logging
     * @return CompletableFuture for async handling
     */
    public CompletableFuture<RecordMetadata> sendAsync(String topic, byte[] message, String messageType) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                KafkaProducer<String, byte[]> producer = getNextProducer();
                ProducerRecord<String, byte[]> record = new ProducerRecord<>(topic, message);
                
                RecordMetadata metadata = producer.send(record).get();
                logger.info("Published KAFKA {}: {} to Topic: {} (Partition: {}, Offset: {})", 
                    messageType, new String(message), topic, metadata.partition(), metadata.offset());
                return metadata;
            } catch (Exception e) {
                logger.error("Error publishing message to KAFKA Topic {}: {}", topic, e.getMessage(), e);
                throw new RuntimeException("Failed to publish message to Kafka", e);
            }
        }, executorService);
    }
    
    /**
     * Send multiple messages asynchronously
     * @param topic Kafka topic
     * @param messages Array of message bytes
     * @param messageType Type of message for logging
     * @return Array of CompletableFutures
     */
    public CompletableFuture<RecordMetadata>[] sendBatchAsync(String topic, byte[][] messages, String messageType) {
        @SuppressWarnings("unchecked")
        CompletableFuture<RecordMetadata>[] futures = new CompletableFuture[messages.length];
        
        for (int i = 0; i < messages.length; i++) {
            if (messages[i] != null) {
                futures[i] = sendAsync(topic, messages[i], messageType);
            }
        }
        
        return futures;
    }
    
    /**
     * Close all producers and executor service
     */
    public void close() {
        logger.info("Closing Kafka Producer Pool...");
        
        // Close all producers
        for (KafkaProducer<String, byte[]> producer : producers) {
            if (producer != null) {
                producer.close();
            }
        }
        
        // Shutdown executor service
        executorService.shutdown();
        logger.info("Kafka Producer Pool closed successfully");
    }
    
    /**
     * Get pool statistics
     */
    public String getPoolStats() {
        return String.format("Kafka Producer Pool Stats - Size: %d, Current Index: %d", 
            poolSize, currentProducerIndex.get());
    }
}
