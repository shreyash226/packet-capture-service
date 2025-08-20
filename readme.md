Live PCAP Capture System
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