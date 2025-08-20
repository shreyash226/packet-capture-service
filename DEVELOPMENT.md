# Live PCAP Capture System - Development Guide

## Quick Start

1. **Setup Development Environment**:
   ```bash
   make dev-setup
   ```

2. **Start Services with Docker**:
   ```bash
   make docker-up
   ```

3. **Access the Application**:
   - UI: http://localhost
   - GraphQL Playground: http://localhost:8080/
   - Kafka UI: http://localhost:8090

## Development Workflow

### Building the Application
```bash
# Build both services
make build

# Build individual services
go build -o bin/graphql-service ./cmd/graphql-service
go build -o bin/device-process-service ./cmd/device-process-service
```

### Running Tests
```bash
# Run all tests
make test

# Run specific tests
go test -v ./tests/
```

### Docker Development
```bash
# Build Docker images
make docker-build

# Start all services
make docker-up

# Stop all services
make docker-down
```

### Local Development (without Docker)

1. **Start Infrastructure**:
   ```bash
   # Start Redis
   docker run -d -p 6379:6379 redis:alpine

   # Start Kafka (with Zookeeper)
   docker run -d -p 2181:2181 --name zookeeper confluentinc/cp-zookeeper:latest
   docker run -d -p 9092:9092 --name kafka --link zookeeper confluentinc/cp-kafka:latest
   ```

2. **Set Environment Variables**:
   ```bash
   export REDIS_ADDR=localhost:6379
   export KAFKA_BROKERS=localhost:9092
   export GRAPHQL_PORT=8080
   export LOG_LEVEL=info
   ```

3. **Run Services**:
   ```bash
   # Terminal 1: GraphQL Service
   ./bin/graphql-service

   # Terminal 2: Device Process Service
   ./bin/device-process-service

   # Terminal 3: Serve UI
   cd web/ui && python3 -m http.server 3000
   ```

## API Usage

### GraphQL Subscription

```graphql
subscription CaptureData($request: CaptureRequestInput!) {
  captureData(request: $request) {
    cid
    clientMac
    context
    sessionId
    action
    results {
      deviceSerial
      status
      details
    }
    packetStreamingData {
      no
      time
      accessPoint
      source
      sourcePort
      destination
      destinationPort
      channel
      channelFrequency
      protocol
      rssi
      length
      frameType
      frameSubType
      bssid
    }
    url
    error {
      code
      message
    }
  }
}
```

### Variables Example

```json
{
  "request": {
    "cid": "customer-123",
    "sessionId": "session-456",
    "startTimestamp": 1692000000,
    "deviceType": "IAP",
    "action": "START",
    "clientMac": "AA:BB:CC:DD:EE:FF",
    "context": "SITE_CONTEXT"
  }
}
```

## Architecture Overview

```
┌─────────────┐    ┌─────────────────────┐    ┌──────────────────────┐
│   Web UI    │◄──►│  GraphQL Service    │◄──►│ Device Process Svc   │
│             │    │  (Port 8080)        │    │  (Port 8081)         │
└─────────────┘    └─────────────────────┘    └──────────────────────┘
                            │                           │
                            ▼                           ▼
                   ┌─────────────────┐      ┌─────────────────────┐
                   │     Redis       │      │       Kafka         │
                   │  (Port 6379)    │      │    (Port 9092)      │
                   └─────────────────┘      └─────────────────────┘
                            │
                            ▼
                   ┌─────────────────┐
                   │  Elasticsearch  │
                   │  (Port 9200)    │
                   └─────────────────┘
```

## Data Flow

1. **Start Capture**: UI → GraphQL → Kafka → Device Service
2. **Staged Responses**: Device Service → Kafka → GraphQL → UI
   - After 3s: START response
   - After 6s: CONFIG_ENABLE response
   - After 9s: FLOW_INSTALL response
   - Every 5s: PACKET_STREAMING data
3. **Stop Capture**: Manual or 5-minute timeout → Final URL response

## Configuration

### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `REDIS_ADDR` | Redis server address | `localhost:6379` |
| `KAFKA_BROKERS` | Kafka broker addresses | `localhost:9092` |
| `GRAPHQL_PORT` | GraphQL service port | `8080` |
| `SESSION_LIMIT` | Max concurrent sessions | `10` |
| `SESSION_TIMEOUT` | Session timeout (seconds) | `300` |
| `LOG_LEVEL` | Logging level | `info` |

### Kafka Topics

- `internal-lpcap-data-processor`: Requests from GraphQL to Device service
- `internal-lpcap-device-responses`: Responses from Device to GraphQL service

## Troubleshooting

### Common Issues

1. **Services not starting**: Check if ports are already in use
2. **WebSocket connection failed**: Ensure GraphQL service is running on port 8080
3. **No packet data**: Verify Kafka connectivity between services
4. **Session limit exceeded**: Check Redis for session counters

### Debugging

```bash
# Check service logs
docker compose -f deploy/docker-compose.yml logs -f graphql-service
docker compose -f deploy/docker-compose.yml logs -f device-process-service

# Check Kafka topics
docker exec -it pcap-kafka kafka-topics --bootstrap-server localhost:9092 --list

# Check Redis data
docker exec -it pcap-redis redis-cli keys "*"
```

## Performance Considerations

- **Session Limit**: Configurable per customer/deployment
- **Packet Rate**: Device service generates 1-3 packets every 5 seconds
- **Memory Usage**: UI keeps only latest 50 packets in display
- **WebSocket**: Automatic reconnection on connection loss

## Security Notes

- CORS is currently open for development
- No authentication implemented (add as needed)
- WebSocket connections should be secured in production
- Environment variables should be secured in production deployments
