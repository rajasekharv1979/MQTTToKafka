# MQTT to Kafka Gateway

A high-performance, enterprise-grade message gateway that bridges MQTT and Apache Kafka, designed for IoT and real-time data streaming applications.

## 🚀 Features

- **High Performance**: Optimized for high-throughput message processing with connection pooling and async processing
- **Fault Tolerant**: Automatic reconnection, error handling, and graceful degradation
- **Configurable**: Comprehensive configuration management through properties files
- **Monitoring**: Built-in health checks, metrics, and logging
- **Scalable**: Producer pooling and thread management for horizontal scaling
- **Enterprise Ready**: Spring Boot framework with production-ready features

## 📋 Table of Contents

- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Configuration](#configuration)
- [Usage](#usage)
- [Performance Tuning](#performance-tuning)
- [Monitoring](#monitoring)
- [Testing](#testing)
- [API Reference](#api-reference)
- [Troubleshooting](#troubleshooting)
- [Contributing](#contributing)
- [License](#license)

## 🏗️ Architecture

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   MQTT Broker   │───▶│  MQTT Gateway    │───▶│  Kafka Cluster  │
│   (IoT Devices) │    │  (This Service)  │    │  (Data Pipeline)│
└─────────────────┘    └──────────────────┘    └─────────────────┘
                              │
                              ▼
                       ┌──────────────────┐
                       │   Heartbeat      │
                       │   Monitoring     │
                       └──────────────────┘
```

### Key Components

1. **MQTT Client Service**: Handles MQTT connections with automatic reconnection
2. **Kafka Producer Pool**: Manages multiple Kafka producers for high throughput
3. **Heartbeat Service**: Sends periodic health status to Kafka
4. **Configuration Management**: Centralized configuration with Spring Boot
5. **Error Handling**: Comprehensive error reporting and recovery

## 🔧 Prerequisites

- **Java 17+**: Required for running the application
- **Maven 3.6+**: For building the project
- **Apache Kafka 2.8+**: Message broker for data pipeline
- **MQTT Broker**: Any MQTT 3.1.1 compatible broker (Eclipse Mosquitto, HiveMQ, etc.)

## 📦 Installation

### 1. Clone the Repository

```bash
git clone https://github.com/rajasekharv1979/MQTTToKafka.git
cd MQTTToKafka
```

### 2. Build the Application

```bash
mvn clean package
```

### 3. Run the Application

```bash
java -jar target/mqtt-to-kafka-gateway-1.0.0.jar <service_name> <ip_address>
```

**Example:**
```bash
java -jar target/mqtt-to-kafka-gateway-1.0.0.jar MyGatewayService 192.168.1.100
```

## ⚙️ Configuration

### Application Properties

The application uses `src/main/resources/application.properties` for configuration:

```properties
# MQTT Configuration
gateway.mqtt.mqtt_host=localhost
gateway.mqtt.mqtt_port=1883
gateway.mqtt.mqtt_topic=+/data/+
gateway.mqtt.mqtt_client_id=mqtt-to-kafka-gateway

# Kafka Configuration
gateway.kafka-publish.kafka_server=localhost:9092
gateway.kafka-publish.kafka_client_id=mqtt-to-kafka-producer
gateway.kafka-publish.kafka_topic=raw-data
gateway.kafka-publish.no_of_producers=3

# Heartbeat Configuration
gateway.heartbeat.topic=heartbeat
gateway.heartbeat.cron_trigger=second
gateway.heartbeat.trigger_at=30
```

### Environment Variables

You can override configuration using environment variables:

```bash
export GATEWAY_MQTT_HOST=your-mqtt-broker.com
export GATEWAY_KAFKA_SERVER=your-kafka-cluster:9092
export GATEWAY_SERVICE_NAME=ProductionGateway
```

### Command Line Arguments

- `<service_name>`: Unique identifier for this gateway instance
- `<ip_address>`: IP address of the gateway service

## 🚀 Usage

### Basic Usage

1. **Start MQTT Broker** (if not already running):
   ```bash
   mosquitto -c /etc/mosquitto/mosquitto.conf
   ```

2. **Start Kafka** (if not already running):
   ```bash
   # Start Zookeeper
   bin/zookeeper-server-start.sh config/zookeeper.properties
   
   # Start Kafka
   bin/kafka-server-start.sh config/server.properties
   ```

3. **Run the Gateway**:
   ```bash
   java -jar target/mqtt-to-kafka-gateway-1.0.0.jar MyGateway 192.168.1.100
   ```

### Docker Usage

```dockerfile
FROM openjdk:17-jre-slim

COPY target/mqtt-to-kafka-gateway-1.0.0.jar app.jar

EXPOSE 8080

ENTRYPOINT ["java", "-jar", "/app.jar"]
```

```bash
docker build -t mqtt-to-kafka-gateway .
docker run -p 8080:8080 mqtt-to-kafka-gateway MyGateway 192.168.1.100
```

## ⚡ Performance Tuning

### JVM Settings

For optimal performance, use these JVM arguments:

```bash
java -Xms512m -Xmx2g -XX:+UseG1GC -XX:MaxGCPauseMillis=200 \
     -jar target/mqtt-to-kafka-gateway-1.0.0.jar MyGateway 192.168.1.100
```

### Kafka Producer Optimization

```properties
# High throughput settings
kafka.producer.batch.size=32768
kafka.producer.linger.ms=10
kafka.producer.compression.type=lz4
kafka.producer.acks=1
kafka.producer.max.in.flight.requests.per.connection=5
```

### MQTT Optimization

```properties
# MQTT performance settings
mqtt.max.inflight=200
mqtt.keep.alive.interval=30
mqtt.connection.timeout=10
```

### Thread Pool Configuration

```properties
# Thread pool settings
gateway.thread.pool.size=20
gateway.async.timeout=60000
```

## 📊 Monitoring

### Health Checks

The application exposes health check endpoints:

- **Health Status**: `GET /actuator/health`
- **Application Info**: `GET /actuator/info`
- **Metrics**: `GET /actuator/metrics`

### Logging

Logs are written to:
- **Console**: Real-time application logs
- **File**: `logs/mqtt-to-kafka-gateway.log` (rotated daily)

### Key Metrics

Monitor these metrics for optimal performance:

- **Message Throughput**: Messages per second
- **Connection Status**: MQTT and Kafka connection health
- **Error Rate**: Failed message processing rate
- **Memory Usage**: JVM heap and non-heap memory
- **Thread Pool**: Active and queued threads

## 🧪 Testing

### Run Unit Tests

```bash
mvn test
```

### Run Integration Tests

```bash
mvn verify
```

### Test Coverage

```bash
mvn jacoco:report
```

### Manual Testing

1. **MQTT Message Test**:
   ```bash
   mosquitto_pub -h localhost -t "device/data/temperature" -m "25.5"
   ```

2. **Kafka Consumer Test**:
   ```bash
   kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic raw-data
   ```

## 📚 API Reference

### Configuration Classes

#### ApplicationConfig
Main configuration class that maps all application properties.

#### MqttConfig
MQTT broker connection settings.

#### KafkaConfig
Kafka cluster connection and producer settings.

#### HeartbeatConfig
Heartbeat service configuration.

### Service Classes

#### MqttClientService
Handles MQTT connections and message processing.

**Key Methods:**
- `isConnected()`: Check connection status
- `getConnectionStatus()`: Get detailed connection info

#### KafkaProducerPool
Manages Kafka producer instances for high throughput.

**Key Methods:**
- `sendAsync(topic, message, type)`: Send message asynchronously
- `sendBatchAsync(topic, messages, type)`: Send multiple messages
- `getPoolStats()`: Get pool statistics

#### HeartbeatService
Sends periodic health status messages.

**Key Methods:**
- `sendHeartbeat()`: Send heartbeat message
- `triggerHeartbeat()`: Manually trigger heartbeat
- `getHeartbeatStatus()`: Get heartbeat configuration status

## 🔍 Troubleshooting

### Common Issues

#### 1. MQTT Connection Failed

**Symptoms**: `Error connecting to MQTT Host`

**Solutions**:
- Verify MQTT broker is running
- Check network connectivity
- Validate MQTT configuration
- Check firewall settings

#### 2. Kafka Connection Failed

**Symptoms**: `Error publishing message to KAFKA`

**Solutions**:
- Verify Kafka cluster is running
- Check Kafka bootstrap servers
- Validate Kafka topic exists
- Check Kafka security settings

#### 3. High Memory Usage

**Symptoms**: OutOfMemoryError or high GC pressure

**Solutions**:
- Increase JVM heap size: `-Xmx4g`
- Optimize Kafka producer batch size
- Reduce thread pool size
- Enable GC logging

#### 4. Message Loss

**Symptoms**: Messages not appearing in Kafka

**Solutions**:
- Check Kafka producer acknowledgments
- Verify MQTT QoS settings
- Monitor error logs
- Check network stability

### Debug Mode

Enable debug logging:

```properties
logging.level.com.mqtttokafka=DEBUG
logging.level.org.apache.kafka=DEBUG
logging.level.org.eclipse.paho=DEBUG
```

### Performance Profiling

Use JProfiler or VisualVM to profile the application:

```bash
java -agentpath:/path/to/jprofiler/bin/linux-x64/libjprofilerti.so=port=8849 \
     -jar target/mqtt-to-kafka-gateway-1.0.0.jar MyGateway 192.168.1.100
```

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch: `git checkout -b feature/new-feature`
3. Commit changes: `git commit -am 'Add new feature'`
4. Push to branch: `git push origin feature/new-feature`
5. Submit a Pull Request

### Development Setup

```bash
# Clone repository
git clone https://github.com/rajasekharv1979/MQTTToKafka.git

# Install dependencies
mvn install

# Run tests
mvn test

# Build application
mvn package
```

### Code Style

- Follow Java naming conventions
- Use meaningful variable and method names
- Add Javadoc comments for public methods
- Maintain test coverage above 80%

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🙏 Acknowledgments

- [Spring Boot](https://spring.io/projects/spring-boot) - Application framework
- [Apache Kafka](https://kafka.apache.org/) - Message streaming platform
- [Eclipse Paho](https://www.eclipse.org/paho/) - MQTT client library
- [Eclipse Mosquitto](https://mosquitto.org/) - MQTT broker

## 📞 Support

For support and questions:

- Create an [Issue](https://github.com/rajasekharv1979/MQTTToKafka/issues)
- Check [Documentation](https://github.com/rajasekharv1979/MQTTToKafka/wiki)
- Review [FAQ](https://github.com/rajasekharv1979/MQTTToKafka/wiki/FAQ)

---

**Made with ❤️ for the IoT and streaming community**
