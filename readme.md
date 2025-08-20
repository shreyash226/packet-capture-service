# 📡 Packet Capture Service

A real-time GraphQL-based packet capture service with WebSocket subscriptions for network monitoring and analysis.

## 🚀 Features

- **Real-time GraphQL WebSocket subscriptions** for packet capture
- **Staged response workflow**: START → CONFIG_ENABLE → FLOW_INSTALL → PACKET_STREAMING
- **Docker containerized microservices** architecture
- **Kafka integration** for inter-service communication
- **Session management** with validation and timeout handling
- **Redis caching** for session state management
- **Comprehensive testing utilities** for WebSocket validation

## 🏗️ Architecture

The system consists of multiple microservices:

| Service | Purpose | Port |
|---------|---------|------|
| **GraphQL Service** | Handles WebSocket subscriptions and GraphQL queries | 8080 |
| **Device Process Service** | Simulates packet capture devices | Internal |
| **Kafka** | Message broker for inter-service communication | 9092 |
| **Redis** | Caching and session management | 6379 |
| **Elasticsearch** | Data storage and indexing | 9200 |
| **Nginx** | Reverse proxy and load balancing | 80 |
| **Kafka UI** | Kafka management interface | 8090 |

## 🛠️ Prerequisites

- **Docker** and **Docker Compose**
- **Go 1.23+**
- **Node.js** (for testing utilities)
- **Git**

## 🚀 Getting Started

### 1. Clone the Repository

```bash
git clone https://github.com/shreyash226/packet-capture-service.git
cd packet-capture-service
```

### 2. Go Dependencies Management

```bash
# Download and organize Go modules
go mod tidy

# Verify dependencies
go mod verify

# Download vendor dependencies (optional)
go mod vendor
```

### 3. Compile and Build Services

```bash
# Build all services using Makefile
make build

# Or build individually:

# Build GraphQL service
go build -o bin/graphql-service ./cmd/graphql-service

# Build Device Process service
go build -o bin/device-process-service ./cmd/device-process-service

# Build with optimizations for production
CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o bin/graphql-service ./cmd/graphql-service
CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o bin/device-process-service ./cmd/device-process-service
```

### 4. Build Docker Images

```bash
# Build GraphQL service image
docker build -t pcap-graphql-service -f Dockerfile.graphql .

# Build Device service image  
docker build -t pcap-device-service -f Dockerfile.device .

# Build both images with tags
docker build -t pcap-graphql-service:latest -f Dockerfile.graphql .
docker build -t pcap-device-service:latest -f Dockerfile.device .
```

## 🐳 Docker Deployment

### Start Services (Docker Compose Up)

```bash
# Start all services with build (recommended for first run)
docker compose -f deploy/docker-compose.yml up --build

# Start in detached mode (background)
docker compose -f deploy/docker-compose.yml up --build -d

# Start only specific services
docker compose -f deploy/docker-compose.yml up kafka redis elasticsearch

# Start without building (if images already exist)
docker compose -f deploy/docker-compose.yml up

# Start with verbose logging
docker compose -f deploy/docker-compose.yml up --build --verbose
```

### Stop Services (Docker Compose Down)

```bash
# Stop all services
docker compose -f deploy/docker-compose.yml down

# Stop and remove all volumes (clears data)
docker compose -f deploy/docker-compose.yml down -v

# Stop and remove all images
docker compose -f deploy/docker-compose.yml down --rmi all

# Stop and remove everything (nuclear option)
docker compose -f deploy/docker-compose.yml down -v --rmi all --remove-orphans
```

### Service Management

```bash
# Restart specific service
docker compose -f deploy/docker-compose.yml restart graphql-service

# Scale services
docker compose -f deploy/docker-compose.yml up --scale graphql-service=2

# View running services
docker compose -f deploy/docker-compose.yml ps

# View service logs
docker compose -f deploy/docker-compose.yml logs

# Follow logs for specific service
docker compose -f deploy/docker-compose.yml logs -f graphql-service

# View last 100 lines of logs
docker compose -f deploy/docker-compose.yml logs --tail=100
```

## 🧪 Testing & Validation

### WebSocket Test Utilities

The project includes several Node.js testing utilities for validating WebSocket functionality:

#### Installation
```bash
# Install Node.js dependencies
npm install ws
```

#### 1. **test-websocket.js** - Basic WebSocket Test
```bash
node test-websocket.js
```
**What it does**:
- Tests basic GraphQL subscription connectivity
- Sends a test capture request
- Receives and displays the first few responses
- Validates connection establishment and data flow
- **Use case**: Quick connectivity test during development

#### 2. **test-websocket-extended.js** - Extended Monitoring
```bash
node test-websocket-extended.js
```
**What it does**:
- Long-running test that monitors the complete staged response workflow
- ✅ Validates START response (after 3 seconds)
- ✅ Validates CONFIG_ENABLE response (after 6 seconds) 
- ✅ Validates FLOW_INSTALL response (after 9 seconds)
- ✅ Validates continuous PACKET_STREAMING responses (every 5 seconds)
- Runs for extended period to test session stability
- **Use case**: End-to-end workflow validation and performance testing

#### 3. **test-websocket-ui.js** - Interactive Test with UI Feedback
```bash
node test-websocket-ui.js
```
**What it does**:
- Provides visual feedback with emojis and colors
- Detailed logging of WebSocket connection lifecycle
- Interactive status updates
- Connection health monitoring
- **Use case**: Visual debugging and demonstration

### Running All Tests
```bash
# Run all WebSocket tests in sequence
npm test

# Or run manually:
echo "Running basic test..."
node test-websocket.js

echo "Running extended test..."
node test-websocket-extended.js

echo "Running UI test..."
node test-websocket-ui.js
```

### Go Tests

```bash
# Run all Go tests
go test ./...

# Run tests with verbose output
go test -v ./...

# Run tests with coverage
go test -cover ./...

# Run specific test file
go test ./tests/

# Run tests and generate coverage report
go test -coverprofile=coverage.out ./...
go tool cover -html=coverage.out
```

## 📡 API Usage

### GraphQL Endpoints

- **GraphQL Playground**: http://localhost:8080/graphql
- **WebSocket Subscriptions**: ws://localhost:8080/graphql

### Sample Subscription

```graphql
subscription {
  captureData(request: {
    cid: "test-customer-123"
    sessionId: "test-session-123"
    startTimestamp: 1692518400
    deviceType: DEVICE_TYPE_ACCESS_POINT
    action: ACTION_START
    clientMac: "00:11:22:33:44:55"
    context: CONTEXT_MANAGED
    captureOptions: {
      source: "wireless"
      interfaceType: "802.11"
      frequencyBands: ["2.4GHz", "5GHz"]
      clients: ["00:11:22:33:44:55"]
      wlans: ["TestWLAN"]
      filter: {
        quickFilters: ["tcp", "http"]
        filterExpressions: ["port 80", "host 192.168.1.1"]
      }
      limit: {
        noOfPackets: 1000
        bytesPerPacket: 1500
        durationInSecond: 300
      }
    }
  }) {
    sessionId
    action
    cid
    clientMac
    context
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
    error {
      code
      message
    }
    url
  }
}
```

### Expected Response Flow

| Stage | Timing | Action | Description |
|-------|--------|--------|-------------|
| 1 | After 3s | **START** | Device initialization confirmation |
| 2 | After 6s | **CONFIG_ENABLE** | Configuration enabled on devices |
| 3 | After 9s | **FLOW_INSTALL** | Flow installation complete |
| 4 | Every 5s | **PACKET_STREAMING** | Continuous packet data streaming |
| 5 | After 5min | **STOP + URL** | Session timeout with download URL |

## 🔧 Development Commands

### Available Makefile Targets

```bash
# Build all services
make build

# Clean build artifacts
make clean

# Run tests
make test

# Build and run locally
make run

# Generate GraphQL schemas
make generate
```

### Manual Development Commands

```bash
# Run GraphQL service locally
go run ./cmd/graphql-service

# Run Device service locally  
go run ./cmd/device-process-service

# Build with race detection (development)
go build -race -o bin/graphql-service ./cmd/graphql-service

# Build with debug information
go build -gcflags="all=-N -l" -o bin/graphql-service ./cmd/graphql-service

# Cross-compile for different platforms
GOOS=windows GOARCH=amd64 go build -o bin/graphql-service.exe ./cmd/graphql-service
GOOS=darwin GOARCH=amd64 go build -o bin/graphql-service-mac ./cmd/graphql-service
```

## 🔍 Monitoring & Management

### Service Health Monitoring

```bash
# Check all service status
docker compose -f deploy/docker-compose.yml ps

# Health check specific service
docker compose -f deploy/docker-compose.yml exec graphql-service curl localhost:8080/health

# Monitor resource usage
docker stats
```

### Management Interfaces

| Interface | URL | Purpose |
|-----------|-----|---------|
| **Kafka UI** | http://localhost:8090 | Kafka topics and messages |
| **GraphQL Playground** | http://localhost:8080/graphql | API testing |
| **Elasticsearch** | http://localhost:9200 | Data storage status |
| **Service Web UI** | http://localhost:80 | Main application interface |

## 🐛 Troubleshooting

### Common Issues & Solutions

#### Port Conflicts
```bash
# Check if ports are in use
sudo lsof -i :8080
sudo lsof -i :9092

# Kill processes using ports
sudo kill -9 $(sudo lsof -t -i:8080)
```

#### Docker Issues
```bash
# Clean Docker system
docker system prune -a

# Reset Docker Compose
docker compose -f deploy/docker-compose.yml down -v
docker compose -f deploy/docker-compose.yml up --build --force-recreate

# Check Docker daemon
docker info
```

### Debug Mode

```bash
# Run services in debug mode
DEBUG=1 docker compose -f deploy/docker-compose.yml up

# Enable verbose logging
export LOG_LEVEL=debug
go run ./cmd/graphql-service
```

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch: `git checkout -b feature-name`
3. Make your changes and test thoroughly
4. Run tests: `make test`
5. Commit changes: `git commit -am 'Add feature: description'`
6. Push to branch: `git push origin feature-name`
7. Create Pull Request

## 📝 License

This project is licensed under the MIT License - see the LICENSE file for details.

---

**Happy packet capturing! 🎯**

For support or questions, please open an issue on GitHub.

## 📋 Original System Specifications
1. Overview
This project consists of two Go services (Go 1.23.0) and 99designs for live packet capture and streaming to a UI through GraphQL subscriptions.

live-pcap-graphql-service — Handles UI interaction over GraphQL subscriptions, validates requests, enforces limits, sends requests to device processing service over Kafka, and streams responses back to the UI.

live-pcap-device-process-service — Simulates device operations, sends staged responses and continuous packet streaming data back to the GraphQL service via Kafka.

2. Architecture
Communication Flow:

UI <-> GraphQL Subscription <-> live-pcap-graphql-service

live-pcap-graphql-service <-> Kafka (topic: internal-lpcap-data-processor) <-> live-pcap-device-process-service

live-pcap-device-process-service <-> Kafka (topic: internal-lpcap-device-responses) <-> live-pcap-graphql-service


3. Data Contracts (Protobuf)
enum Action {
  ACTION_UNSPECIFIED = 0;
  START = 1;
  STOP = 2;
  CONFIG_ENABLE = 3;
  CONFIG_DISABLE = 4;
  FLOW_INSTALL = 5;
  FLOW_DELETE = 6;
  PACKET_STREAMING = 7;
}

enum DeviceType {
  DEVICE_TYPE_UNSPECIFIED = 0;
  IAP = 1;
  SWITCH = 2;
  GATEWAY = 3;
}

enum Context {
  CONTEXT_UNSPECIFIED = 0;
  SITE_CONTEXT = 1;
  CLIENT_CONTEXT = 2;
}

enum Status {
  STATUS_UNSPECIFIED = 0;
  SUCCESS = 1;
  FAILURE = 2;
}


4. CaptureRequest
message CaptureRequest {
  string cid = 1;                      // mandatory: customer id
  string session_id = 2;               // mandatory: session id
  int64 start_timestamp = 3;           // mandatory: Unix epoch
  DeviceType device_type = 4;          // mandatory
  Action action = 5;                   // mandatory: START or STOP
  CaptureOptions capture_options = 6;  // optional
  string client_mac = 7;               // mandatory: MAC address
  Context context = 8;                 // mandatory
}

message CaptureOptions {
  string source = 1;
  string interface_type = 2;
  repeated string frequency_bands = 3;
  repeated string clients = 4;
  repeated string wlans = 5;
  int32 port_no = 6;
  CaptureFilter filter = 7;
  CaptureLimit limit = 8;
}

message CaptureFilter {
  repeated string quick_filters = 1;
  repeated string filter_expressions = 2;
}

message CaptureLimit {
  int32 no_of_packets = 1;
  int32 bytes_per_packet = 2;
  int32 duration_in_second = 3;
}

5. CaptureResponse
message CaptureResponse {
  string cid = 1;
  string client_mac = 2;
  Context context = 3;
  string session_id = 4;
  Action action = 5;
  repeated Result results = 6;
  repeated PacketStreamingData packet_streaming_data = 7;
}

message Result {
  string deviceSerial = 1;
  Status status = 2;
  string details = 3;
}

message PacketStreamingData {
  int32 no = 1;
  string time = 2;
  string access_point = 3;
  string source = 4;
  int32 source_port = 5;
  string destination = 6;
  int32 destination_port = 7;
  int32 channel = 8;
  double channel_frequency = 9;
  string protocol = 10;
  int32 rssi = 11;
  int32 length = 12;
  string frame_type = 13;
  string frame_sub_type = 14;
  string bssid = 15;
}

4. Workflow
Start Sequence
UI sends CaptureRequest over GraphQL subscription with action=START.
live-pcap-graphql-service validates request parameters.
Checks ElastiCache for session_id counter:
    If counter > 10 → return error (code 429) and close WebSocket.
    Else → increment counter and store.

Starts a 5-minute session timer.
Publishes request to Kafka topic internal-lpcap-data-processor.
live-pcap-device-process-service consumes request.
Sends staged responses to Kafka topic internal-lpcap-device-responses:
    -After 3 sec: START
    -After another 3 sec: CONFIG_ENABLE
    -After another 3 sec: FLOW_INSTALL
    -Then every 5 sec: PACKET_STREAMING with dummy packet data.

live-pcap-graphql-service consumes responses and streams to UI.

Stop Sequence
Triggered by:

UI sending CaptureRequest with action=STOP, or
    -5-minute session timer expiry.
    -live-pcap-graphql-service sends STOP request to Kafka topic internal-lpcap-data-processor.

Sends { "url": "http://google.com/" } as final GraphQL message to UI.
Decrements session_id counter in ElastiCache.
Closes WebSocket.

5. Validations
Order:

Mandatory fields must be present: cid, session_id, start_timestamp, device_type, action, client_mac, context.
Enum fields must have valid values (device_type, action, context).
ElastiCache session_id limit check (max 10).
If invalid, return {code, message} and close WebSocket.

6. Timers & State Management
| Event                                             | Delay / Interval | Action                                  |
| ------------------------------------------------- | ---------------- | --------------------------------------- |
| After receiving request in device-process-service | 3 sec            | Send `START`                            |
| After START                                       | 3 sec            | Send `CONFIG_ENABLE`                    |
| After CONFIG\_ENABLE                              | 3 sec            | Send `FLOW_INSTALL`                     |
| After FLOW\_INSTALL                               | Every 5 sec      | Send `PACKET_STREAMING`                 |
| From GraphQL subscription start                   | 5 min            | Send STOP, URL to UI, decrement counter |

7. Dummy Data Specs
Result Example:

json

[
  {"deviceSerial": "ABC123", "status": "SUCCESS", "details": "Device initialized"},
  {"deviceSerial": "XYZ456", "status": "SUCCESS", "details": "Device initialized"}
]
PacketStreamingData Example:

json

{
  "no": 1,
  "time": "2025-08-12T12:00:00Z",
  "access_point": "AP-1",
  "source": "192.168.1.10",
  "source_port": 1234,
  "destination": "192.168.1.20",
  "destination_port": 5678,
  "channel": 6,
  "channel_frequency": 2437,
  "protocol": "TCP",
  "rssi": -45,
  "length": 512,
  "frame_type": "Management",
  "frame_sub_type": "Beacon",
  "bssid": "AA:BB:CC:DD:EE:FF"
}

Development & Deployment
This service must be containerized and orchestrated using Docker and Docker Compose.
Requirements:
Create a Dockerfile for the backend service.
Create a docker-compose.yml that runs:
    -The backend service
    - All the app needed like kakfa , grapfql fedration , UI with start and stop button and to show the data from BE 
    Redis (for caching / session store)
    Elasticache / ElasticSearch service
Services should communicate via an internal Docker network.

Use .env files to store sensitive credentials.

Development

- Build and start all services:

  docker compose -f deploy/docker-compose.yml up --build

- Stop all services:

  docker compose -f deploy/docker-compose.yml down

Environment

- REDIS_ADDR, KAFKA_BROKERS are read by the GraphQL service
- Internal Kafka topics:
  - internal-lpcap-data-processor
  - internal-lpcap-device-responses