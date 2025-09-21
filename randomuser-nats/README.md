# RandomUser → NATS JetStream High-Throughput Pipeline

## 🚀 Quick Start (10K Messages/Second)
```bash
docker compose up --build
```

* **Publisher**: Optimized for 10,000 messages/second with concurrent workers
* **Cursor**: High-performance JetStream consumer with throughput monitoring
* **NATS JetStream**: Configured for high-throughput with persistence
* **Monitoring**: Real-time performance dashboard at [http://localhost:8222/](http://localhost:8222/)

## 📊 Performance Monitoring

### Real-time Monitoring
```bash
# In a separate terminal, run the performance monitor
python3 monitor.py
```

### Key Metrics to Watch
- **Message Rate**: Target 10,000 msg/sec
- **Queue Size**: Should stay manageable (< 50K)
- **Memory Usage**: Monitor NATS and publisher memory
- **Error Rates**: Check logs for any failures

## ⚙️ Performance Tuning

### Environment Variables
- `TARGET_RATE_PER_SECOND`: Target messages per second (default: 10000)
- `CONCURRENT_PUBLISHERS`: Number of publisher workers (default: 10)
- `BATCH_SIZE`: Messages per API fetch (default: 100)
- `RANDOMUSER_URL`: API endpoint with batch size

## Project Structure

```
randomuser-nats/
├─ docker-compose.yml
├─ README.md
├─ publisher/
│  ├─ Dockerfile
│  ├─ app.py
│  └─ requirements.txt
└─ cursor/
   ├─ Dockerfile
   ├─ app.py
   └─ requirements.txt
```

## Features

- **Publisher Service**: Fetches data from RandomUser API, flattens nested JSON, and publishes to NATS JetStream
- **Cursor Service**: Durable JetStream consumer that consumes and prints flattened user data
- **NATS JetStream**: Persistent message streaming with monitoring dashboard
- **Docker Compose**: Complete containerized setup ready to run

## Environment Variables

### High-Throughput Configuration
```yaml
# Example: Scale to 20K messages/second
publisher:
  environment:
    TARGET_RATE_PER_SECOND: "20000"
    CONCURRENT_PUBLISHERS: "20"
    BATCH_SIZE: "200"
```

### Publisher Variables
- `TARGET_RATE_PER_SECOND`: Messages per second target
- `CONCURRENT_PUBLISHERS`: Number of async publisher workers
- `BATCH_SIZE`: Users per API fetch (affects efficiency)
- `RANDOMUSER_URL`: API endpoint with parameters

### Cursor Variables
- `DELIVER_ALL_AVAILABLE`: Replay from start (false for performance)
- `CONSUMER_NAME`: Durable consumer name
- `STREAM_NAME`: JetStream stream name

## Monitoring

- NATS server metrics: [http://localhost:8222/](http://localhost:8222/)
- View connections, JetStream streams, consumers, and message flow

## Notes

- NATS JetStream is used for message persistence (modern replacement for NATS Streaming)
- Messages are stored in a Docker volume for persistence across restarts
- The flattened JSON includes both normalized fields and complete flat representation
- Durable consumers ensure no message loss and at-least-once delivery
