# 🚀 NATS Streaming Pipeline - High-Volume Data Processing

An enterprise-grade high-volume data streaming pipeline using NATS JetStream, Benthos, and Docker for processing 500K records every 30 minutes (10GB/hour throughput).

## 📋 Table of Contents

- [Architecture Overview](#architecture-overview)
- [System Components](#system-components)
- [Build & Deployment](#build--deployment)
- [Performance Monitoring](#performance-monitoring)
- [API Endpoints](#api-endpoints)
- [Configuration](#configuration)
- [Troubleshooting](#troubleshooting)

## 🏗️ Architecture Overview

```mermaid
graph TB
    subgraph "Data Sources"
        API[RandomUser Mock API<br/>Port 3000]
    end
    
    subgraph "Message Processing"
        BENTHOS[Benthos Pipeline<br/>Port 4195]
        API --> BENTHOS
    end
    
    subgraph "Message Broker"
        NATS[NATS JetStream<br/>Port 4222]
        MONITOR[NATS Monitor<br/>Port 8222]
        BENTHOS --> NATS
    end
    
    subgraph "High-Volume Parallel Consumers"
        CURSOR1[Cursor Consumer 1]
        CURSOR2[Cursor Consumer 2]
        CURSOR3[Cursor Consumer 3]
        CURSOR4[Cursor Consumer 4]
        CONSUMER_MON[Consumer Monitor]
        NATS --> CURSOR1
        NATS --> CURSOR2
        NATS --> CURSOR3
        NATS --> CURSOR4
        NATS --> CONSUMER_MON
    end
    
    subgraph "Monitoring & Analytics"
        DASHBOARD[Performance Dashboard<br/>Port 5001]
        SPEED_MON[Speed Monitor]
        LOG_MON[Log Monitor]
        
        NATS --> DASHBOARD
        BENTHOS --> SPEED_MON
        BENTHOS --> LOG_MON
    end
    
    subgraph "Network"
        NET[nats-network<br/>Bridge Network]
        API -.-> NET
        BENTHOS -.-> NET
        NATS -.-> NET
        CURSOR -.-> NET
        DASHBOARD -.-> NET
        CONSUMER_MON -.-> NET
        SPEED_MON -.-> NET
        LOG_MON -.-> NET
    end

    classDef api fill:#e1f5fe
    classDef processing fill:#f3e5f5
    classDef broker fill:#e8f5e8
    classDef consumer fill:#fff3e0
    classDef monitoring fill:#fce4ec
    classDef network fill:#f1f8e9
    
    class API api
    class BENTHOS processing
    class NATS,MONITOR broker
    class CURSOR,CONSUMER_MON consumer
    class DASHBOARD,SPEED_MON,LOG_MON monitoring
    class NET network
```

## 🔧 System Components

### Core Services

| Service | Purpose | Port | Technology |
|---------|---------|------|------------|
| **Mock API** | Generates 500K RandomUser records | 3000 | Python Flask (2GB RAM) |
| **Benthos** | High-volume data processing pipeline | 4195 | Go-based stream processor (8GB RAM) |
| **NATS** | Message broker with JetStream | 4222 | NATS Server 2.10.7 (4GB RAM) |
| **Cursor Consumers (x4)** | Parallel message consumption | - | Python NATS clients (1GB each) |

### Monitoring Services

| Service | Purpose | Port | Technology |
|---------|---------|------|------------|
| **Dashboard** | Real-time performance UI | 5001 | Python Flask + HTML/JS |
| **NATS Monitor** | NATS server monitoring | 8222 | Built-in NATS monitoring |
| **Speed Monitor** | Throughput monitoring | - | Python NATS client |
| **Consumer Monitor** | Message consumption tracking | - | Python NATS client |
| **Log Monitor** | Container log analysis | - | Alpine + Docker CLI |

## 🚀 Build & Deployment

### Prerequisites

- Docker & Docker Compose
- **32GB+ RAM recommended** for high-volume processing
- **16+ CPU cores** for optimal performance
- Ports 3000, 4195, 4222, 5001, 8222 available
- **SSD storage** for NATS JetStream persistence

### Quick Start

```bash
# Clone and navigate to project
cd nats-streaming-poc/randomuser-nats

# Start all services
docker-compose up -d

# Check service status
docker-compose ps

# View logs
docker-compose logs -f benthos
```

### Build Architecture

```mermaid
graph LR
    subgraph "Build Process"
        SRC[Source Code] --> BUILD[Docker Build]
        BUILD --> IMG[Container Images]
        IMG --> DEPLOY[Docker Compose Deploy]
    end
    
    subgraph "Container Images"
        IMG1[mock-api:latest]
        IMG2[nats:2.10.7]
        IMG3[jeffail/benthos:4.25.0]
        IMG4[dashboard:latest]
        IMG5[monitors:latest]
    end
    
    subgraph "Runtime Environment"
        NET[nats-network]
        VOL[jetstream_data]
        DEPLOY --> NET
        DEPLOY --> VOL
    end
```

### Service Dependencies

```mermaid
graph TD
    NATS[NATS Server] --> BENTHOS[Benthos Pipeline]
    API[Mock API] --> BENTHOS
    BENTHOS --> CURSOR[Cursor Consumer]
    BENTHOS --> MONITORS[Monitoring Services]
    NATS --> MONITORS
    NATS --> DASHBOARD[Performance Dashboard]
```

## 📊 Performance Monitoring

### Real-time Dashboard (Port 5001)

- **Total Messages**: Live count of processed records
- **Current Rate**: Messages per second (real-time)
- **Average Rate**: Overall processing throughput
- **Latest Record**: Most recently processed user data
- **Auto-refresh**: Updates every 100ms

### Key Performance Metrics

```bash
# Current throughput
curl http://localhost:5001/api/stats | jq '.current_rate'

# NATS server stats
curl http://localhost:8222/varz | jq '.in_msgs, .out_msgs'

# Benthos metrics
curl http://localhost:4195/stats
```

### Expected Performance

- **Processing Rate**: 500,000 records every 30 minutes
- **Throughput**: ~278 messages/second sustained, 16,667 msg/sec burst
- **Batch Size**: 500K users per API call
- **API Frequency**: Every 30 minutes
- **Data Volume**: 10GB/hour
- **Memory Usage**: ~20GB total across all services
- **Parallel Processing**: 4 consumer instances for load distribution

## 🌐 API Endpoints

### External Endpoints

| Endpoint | Service | Purpose |
|----------|---------|---------|
| `http://localhost:3000/api?results=500000` | Mock API | High-volume RandomUser data generation |
| `http://localhost:4195/stats` | Benthos | Processing statistics |
| `http://localhost:4222` | NATS | Message broker |
| `http://localhost:5001` | Dashboard | Performance monitoring UI |
| `http://localhost:8222` | NATS Monitor | Server monitoring |

### Internal Communication

```mermaid
sequenceDiagram
    participant API as Mock API
    participant B as Benthos
    participant N as NATS
    participant C as Consumers
    participant D as Dashboard
    
    loop Every 30 minutes
        B->>API: GET /api?results=500000
        API->>B: 500K JSON user records (~10GB)
        B->>B: Process & transform in batches
        B->>N: Publish 500K messages to randomuser.benthos.v1
        N->>C: Distribute to 4 parallel consumers
        N->>D: Stream metrics for monitoring
    end
```

## ⚙️ Configuration

### Environment Variables

```yaml
# NATS Configuration
NATS_URL: "nats://nats:4222"
STREAM_NAME: "RANDOMUSER"
SUBJECT: "randomuser.benthos.v1"

# Performance Tuning
GOMAXPROCS: 4
DELIVER_ALL_AVAILABLE: "false"
```

### Resource Limits

```yaml
# High-performance services
benthos:
  memory: 1GB
  cpus: '2.0'

# Monitoring services  
dashboard:
  memory: 512MB
  cpus: '1.0'
```

### Network Configuration

```yaml
networks:
  nats-network:
    driver: bridge
```

## 🔍 Data Flow

### Message Structure

```json
{
  "name": {"first": "John", "last": "Doe"},
  "email": "john.doe@example.com",
  "location": {
    "city": "New York",
    "state": "NY", 
    "country": "United States"
  },
  "dob": {"age": 30},
  "phone": "(555) 123-4567",
  "cell": "(555) 987-6543"
}
```

### High-Volume Processing Pipeline

1. **Batch Data Ingestion**: Mock API generates 500K users every 30 minutes
2. **High-Throughput Transformation**: Benthos processes 500K records in parallel batches
3. **Bulk Message Publishing**: 500K clean records sent to NATS JetStream
4. **Parallel Distribution**: 4 consumer instances process messages concurrently
5. **Real-time Monitoring**: Dashboard tracks 10GB/hour throughput metrics

## 🛠️ Troubleshooting

### Common Issues

**Services not starting:**
```bash
# Clean up and restart
docker-compose down --remove-orphans
docker-compose up -d
```

**Network connectivity issues:**
```bash
# Check network status
docker network ls
docker network inspect randomuser-nats_nats-network
```

**Performance issues:**
```bash
# Check resource usage
docker stats
docker-compose logs benthos | tail -20
```

### Health Checks

```bash
# Verify all services
curl http://localhost:3000/api?results=1  # Mock API
curl http://localhost:4195/ping          # Benthos
curl http://localhost:8222/varz          # NATS
curl http://localhost:5001/api/stats     # Dashboard
```

### Log Analysis

```bash
# Service-specific logs
docker-compose logs -f benthos
docker-compose logs -f dashboard
docker-compose logs -f nats

# Performance monitoring
docker-compose logs -f benthos-monitor
docker-compose logs -f consumer-monitor
```

## 📈 High-Volume Production Deployment

### Resource Requirements

**Minimum System Requirements:**
- **CPU**: 16 cores (32 recommended)
- **RAM**: 32GB (64GB recommended)
- **Storage**: 1TB SSD for NATS persistence
- **Network**: 10Gbps for high throughput

**Container Resource Allocation:**
- **Benthos**: 8GB RAM, 4 CPU cores
- **NATS**: 4GB RAM, 2 CPU cores  
- **Mock API**: 2GB RAM, 2 CPU cores
- **4x Consumers**: 1GB RAM, 1 CPU core each
- **Monitoring**: 2GB RAM, 1 CPU core total

### Horizontal Scaling

- **Multiple Benthos Instances**: Scale processing pipeline
- **Consumer Pool Scaling**: Add more consumer instances (8-16 recommended)
- **NATS Clustering**: Multi-node NATS deployment for HA
- **Load Balancing**: Distribute API requests across instances

### Production Optimizations

- **NATS JetStream Clustering**: 3-node cluster for high availability
- **Persistent Storage**: NVMe SSD for NATS data persistence
- **Memory Optimization**: Tune JVM/Go GC for high throughput
- **Network Tuning**: Optimize TCP buffers for 10GB/hour throughput
- **Monitoring & Alerting**: Prometheus + Grafana for metrics
- **Log Aggregation**: ELK stack for centralized logging

---

## 🚀 Quick Commands

```bash
# Start everything
docker-compose up -d

# Stop everything  
docker-compose down

# Rebuild specific service
docker-compose build dashboard
docker-compose up -d dashboard

# View real-time logs
docker-compose logs -f

# Check high-volume performance
curl http://localhost:5001/api/stats | jq
curl http://localhost:3000/api?results=500000 | head -20
```

## 🎯 High-Volume Performance Targets

- **Sustained Throughput**: 500K records/30min (278 msg/sec)
- **Burst Throughput**: 16,667 msg/sec during processing
- **Data Volume**: 10GB/hour sustained
- **Latency**: <100ms per message processing
- **Availability**: 99.9% uptime with proper clustering
- **Scalability**: Linear scaling to 50M+ records/hour

---

**Built with ❤️ for Enterprise High-Volume Data Processing using NATS, Benthos, Docker, and Python**