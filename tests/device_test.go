package device

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/pcap-system/internal/graphql"
	"github.com/sirupsen/logrus"
)

type MockKafkaClient struct {
	PublishedMessages []interface{}
	PublishError      error
}

func (m *MockKafkaClient) Publish(topic string, message interface{}) error {
	if m.PublishError != nil {
		return m.PublishError
	}
	m.PublishedMessages = append(m.PublishedMessages, message)
	return nil
}

func (m *MockKafkaClient) Subscribe(ctx context.Context, topics []string, handler func([]byte) error) error {
	return nil
}

func (m *MockKafkaClient) Close() error {
	return nil
}

func TestGenerateDummyPacketData(t *testing.T) {
	logger := logrus.New()
	kafkaClient := &MockKafkaClient{}
	service := NewService(kafkaClient, logger)

	sessionData := &SessionData{
		SessionID:     "test-session",
		CID:           "test-cid",
		ClientMac:     "AA:BB:CC:DD:EE:FF",
		Context:       graphql.ContextSiteContext,
		IsActive:      true,
		PacketCounter: 1,
		StopChan:      make(chan struct{}),
	}

	packets := service.generateDummyPacketData(sessionData)

	// Should generate 1-3 packets
	if len(packets) < 1 || len(packets) > 3 {
		t.Errorf("Expected 1-3 packets, got %d", len(packets))
	}

	for i, packet := range packets {
		if packet.No != sessionData.PacketCounter+i {
			t.Errorf("Expected packet number %d, got %d", sessionData.PacketCounter+i, packet.No)
		}

		if packet.Time == "" {
			t.Error("Packet time should not be empty")
		}

		if packet.AccessPoint == "" {
			t.Error("Access point should not be empty")
		}

		if packet.Source == "" {
			t.Error("Source should not be empty")
		}

		if packet.Destination == "" {
			t.Error("Destination should not be empty")
		}

		if packet.Protocol == "" {
			t.Error("Protocol should not be empty")
		}

		if packet.FrameType == "" {
			t.Error("Frame type should not be empty")
		}

		if packet.FrameSubType == "" {
			t.Error("Frame sub type should not be empty")
		}

		if packet.Bssid == "" {
			t.Error("BSSID should not be empty")
		}

		// Validate ranges
		if packet.Channel < 1 || packet.Channel > 11 {
			t.Errorf("Channel should be 1-11, got %d", packet.Channel)
		}

		if packet.Rssi > -30 || packet.Rssi < -80 {
			t.Errorf("RSSI should be -30 to -80, got %d", packet.Rssi)
		}

		if packet.Length < 64 || packet.Length > 1564 {
			t.Errorf("Length should be 64-1564, got %d", packet.Length)
		}

		if packet.SourcePort < 1024 || packet.SourcePort > 65535 {
			t.Errorf("Source port should be 1024-65535, got %d", packet.SourcePort)
		}

		if packet.DestinationPort < 1024 || packet.DestinationPort > 65535 {
			t.Errorf("Destination port should be 1024-65535, got %d", packet.DestinationPort)
		}
	}
}

func TestCreateResponse(t *testing.T) {
	logger := logrus.New()
	kafkaClient := &MockKafkaClient{}
	service := NewService(kafkaClient, logger)

	sessionData := &SessionData{
		SessionID:     "test-session",
		CID:           "test-cid",
		ClientMac:     "AA:BB:CC:DD:EE:FF",
		Context:       graphql.ContextSiteContext,
		IsActive:      true,
		PacketCounter: 1,
		StopChan:      make(chan struct{}),
	}

	results := []*graphql.Result{
		{DeviceSerial: "ABC123", Status: graphql.StatusSuccess, Details: "Test result"},
	}

	packetData := []*graphql.PacketStreamingData{
		{
			No:               1,
			Time:             time.Now().Format(time.RFC3339),
			AccessPoint:      "AP-1",
			Source:           "192.168.1.1",
			SourcePort:       8080,
			Destination:      "192.168.1.2",
			DestinationPort:  9090,
			Channel:          6,
			ChannelFrequency: 2437.0,
			Protocol:         "TCP",
			Rssi:             -45,
			Length:           1024,
			FrameType:        "Data",
			FrameSubType:     "QoS Data",
			Bssid:            "AA:BB:CC:DD:EE:FF",
		},
	}

	response := service.createResponse(sessionData, graphql.ActionPacketStreaming, results, packetData)

	if response.CID != sessionData.CID {
		t.Errorf("Expected CID %s, got %s", sessionData.CID, response.CID)
	}

	if response.ClientMac != sessionData.ClientMac {
		t.Errorf("Expected ClientMac %s, got %s", sessionData.ClientMac, response.ClientMac)
	}

	if response.Context != sessionData.Context {
		t.Errorf("Expected Context %v, got %v", sessionData.Context, response.Context)
	}

	if response.SessionID != sessionData.SessionID {
		t.Errorf("Expected SessionID %s, got %s", sessionData.SessionID, response.SessionID)
	}

	if response.Action != graphql.ActionPacketStreaming {
		t.Errorf("Expected Action %v, got %v", graphql.ActionPacketStreaming, response.Action)
	}

	if len(response.Results) != 1 {
		t.Errorf("Expected 1 result, got %d", len(response.Results))
	}

	if len(response.PacketStreamingData) != 1 {
		t.Errorf("Expected 1 packet, got %d", len(response.PacketStreamingData))
	}
}

func TestHandleStartRequest(t *testing.T) {
	logger := logrus.New()
	kafkaClient := &MockKafkaClient{}
	service := NewService(kafkaClient, logger)

	req := &graphql.CaptureRequest{
		CID:            "test-cid",
		SessionID:      "test-session",
		StartTimestamp: time.Now().Unix(),
		DeviceType:     graphql.DeviceTypeIap,
		Action:         graphql.ActionStart,
		ClientMac:      "AA:BB:CC:DD:EE:FF",
		Context:        graphql.ContextSiteContext,
	}

	err := service.handleStartRequest(req)

	if err != nil {
		t.Errorf("Expected no error, got %v", err)
	}

	// Check if session data was created
	sessionData, exists := service.sessions[req.SessionID]
	if !exists {
		t.Error("Session data should be created")
	}

	if sessionData.CID != req.CID {
		t.Errorf("Expected CID %s, got %s", req.CID, sessionData.CID)
	}

	if sessionData.SessionID != req.SessionID {
		t.Errorf("Expected SessionID %s, got %s", req.SessionID, sessionData.SessionID)
	}

	if !sessionData.IsActive {
		t.Error("Session should be active")
	}

	// Wait a bit for the goroutine to potentially start
	time.Sleep(100 * time.Millisecond)
}

func TestHandleStopRequest(t *testing.T) {
	logger := logrus.New()
	kafkaClient := &MockKafkaClient{}
	service := NewService(kafkaClient, logger)

	// Create a session first
	sessionData := &SessionData{
		SessionID:     "test-session",
		CID:           "test-cid",
		ClientMac:     "AA:BB:CC:DD:EE:FF",
		Context:       graphql.ContextSiteContext,
		IsActive:      true,
		PacketCounter: 1,
		StopChan:      make(chan struct{}),
	}
	service.sessions["test-session"] = sessionData

	req := &graphql.CaptureRequest{
		SessionID: "test-session",
		Action:    graphql.ActionStop,
	}

	err := service.handleStopRequest(req)

	if err != nil {
		t.Errorf("Expected no error, got %v", err)
	}

	// Check if session was removed
	_, exists := service.sessions[req.SessionID]
	if exists {
		t.Error("Session should be removed")
	}
}

func TestHandleRequest(t *testing.T) {
	logger := logrus.New()
	kafkaClient := &MockKafkaClient{}
	service := NewService(kafkaClient, logger)

	// Test START request
	startReq := graphql.CaptureRequest{
		CID:            "test-cid",
		SessionID:      "test-session",
		StartTimestamp: time.Now().Unix(),
		DeviceType:     graphql.DeviceTypeIap,
		Action:         graphql.ActionStart,
		ClientMac:      "AA:BB:CC:DD:EE:FF",
		Context:        graphql.ContextSiteContext,
	}

	data, err := json.Marshal(startReq)
	if err != nil {
		t.Fatal("Failed to marshal request:", err)
	}

	err = service.handleRequest(data)
	if err != nil {
		t.Errorf("Expected no error for START request, got %v", err)
	}

	// Test STOP request
	stopReq := graphql.CaptureRequest{
		SessionID: "test-session",
		Action:    graphql.ActionStop,
	}

	data, err = json.Marshal(stopReq)
	if err != nil {
		t.Fatal("Failed to marshal request:", err)
	}

	err = service.handleRequest(data)
	if err != nil {
		t.Errorf("Expected no error for STOP request, got %v", err)
	}

	// Test invalid JSON
	err = service.handleRequest([]byte("invalid json"))
	if err == nil {
		t.Error("Expected error for invalid JSON")
	}
}
