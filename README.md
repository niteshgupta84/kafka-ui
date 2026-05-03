# Kafka Explorer 🚀

A full-stack Kafka management UI — Spring Boot backend + pure HTML/JS frontend with zero build step.

## Features

| Feature | Details |
|---|---|
| **Multi-Environment** | Save multiple Kafka environments with color tags, test connections |
| **Cluster Overview** | Broker count, topics, consumer groups, response time, status |
| **Topic Management** | List, create (with configs), delete topics |
| **Topic Detail** | Full config dump, per-partition offsets, ISR status |
| **Message Browser** | Browse messages with filter, per-partition view, offset seek |
| **Message Producer** | Produce with key, headers, specific partition, JSON formatter |
| **Message Detail** | Full value view with pretty-print JSON, copy to clipboard |
| **Consumer Groups** | List all consumer groups and their state |
| **Security Support** | PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL (PLAIN/SCRAM) |

## Quick Start

### Prerequisites
- **Java 21+**
- **Maven 3.8+**
- **Docker + Docker Compose** (for local Kafka)

### Option A: Automated (Mac/Linux)
```bash
chmod +x start.sh
./start.sh
```

### Option B: Automated (Windows)
```bat
start.bat
```

### Option C: Manual Step-by-Step

**1. Start Kafka**
```bash
docker compose up -d
```

**2. Build and run backend**
```bash
cd backend
mvn clean package -DskipTests
java -jar target/kafka-explorer-backend-1.0.0.jar
```

**3. Open frontend**
```bash
open frontend/index.html
# or on Windows: start frontend\index.html
```

**4. Add environment in the UI**
- Click "Add Environment"
- Name: `Local Dev`
- Bootstrap Servers: `localhost:9092`
- Security: `PLAINTEXT`
- Save & select from dropdown

## Project Structure

```
kafka-explorer/
├── backend/                         # Spring Boot API
│   ├── pom.xml
│   └── src/main/java/com/kafkaexplorer/
│       ├── KafkaExplorerApplication.java
│       ├── controller/
│       │   ├── EnvironmentController.java   # CRUD for environments
│       │   └── ClusterController.java       # All Kafka operations
│       ├── service/
│       │   ├── KafkaClientService.java      # Core Kafka admin/producer/consumer
│       │   └── EnvironmentService.java      # Persistence to ~/.kafka-explorer/
│       ├── model/                           # All DTOs
│       └── config/CorsConfig.java
├── frontend/
│   └── index.html                   # Single-file React-like UI (vanilla JS)
├── docker-compose.yml               # Kafka + Zookeeper + sample data
├── start.sh                         # Mac/Linux startup
├── start.bat                        # Windows startup
└── README.md
```

## API Reference

### Environments
| Method | Endpoint | Description |
|---|---|---|
| GET | `/api/environments` | List all environments |
| POST | `/api/environments` | Create environment |
| PUT | `/api/environments/{id}` | Update environment |
| DELETE | `/api/environments/{id}` | Delete environment |
| POST | `/api/environments/{id}/test` | Test connection |

### Cluster & Topics
| Method | Endpoint | Description |
|---|---|---|
| GET | `/api/environments/{id}/cluster` | Cluster info + brokers |
| GET | `/api/environments/{id}/topics` | List all topics |
| POST | `/api/environments/{id}/topics` | Create topic |
| GET | `/api/environments/{id}/topics/{topic}` | Topic detail + configs |
| DELETE | `/api/environments/{id}/topics/{topic}` | Delete topic |

### Messages
| Method | Endpoint | Description |
|---|---|---|
| GET | `/api/environments/{id}/topics/{topic}/messages?limit=100` | Browse messages |
| POST | `/api/environments/{id}/topics/{topic}/messages` | Produce message |

### Consumer Groups
| Method | Endpoint | Description |
|---|---|---|
| GET | `/api/environments/{id}/consumer-groups` | List consumer groups |

## Connecting to Secured Kafka

### SASL/PLAIN (Confluent Cloud)
```
Bootstrap Servers: pkc-xxxx.region.aws.confluent.cloud:9092
Security Protocol: SASL_SSL
SASL Mechanism: PLAIN
Username: <API_KEY>
Password: <API_SECRET>
```

### SCRAM
```
Security Protocol: SASL_PLAINTEXT  (or SASL_SSL)
SASL Mechanism: SCRAM-SHA-256
Username: <username>
Password: <password>
```

## Extending the App

### Add Schema Registry support
Add to `KafkaClientService`:
```java
public List<String> listSchemas(String schemaRegistryUrl) {
    // Call Schema Registry REST API
}
```

### Add Kafka Streams monitoring
Extend `ConsumerGroupController` to fetch stream thread metrics via JMX.

### Add message search
Add a `searchMessages()` method that deserializes and filters by key/value pattern.
