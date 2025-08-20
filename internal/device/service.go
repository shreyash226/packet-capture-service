package device

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/pcap-system/internal/graphql"
	"github.com/pcap-system/internal/kafka"
	"github.com/sirupsen/logrus"
)

type Service struct {
	kafkaClient       *kafka.Client
	logger            *logrus.Logger
	sessions          map[string]*SessionData
	sessionsMux       sync.RWMutex
	activeSessions    map[string]map[string]map[string]*SessionData // [customerID][sessionID][mac] = SessionData
	activeSessionsMux sync.RWMutex
}

type SessionData struct {
	SessionID     string
	CID           string
	ClientMac     string
	Context       graphql.Context
	IsActive      bool
	PacketCounter int
	StopChan      chan struct{}
}

func NewService(kafkaClient *kafka.Client, logger *logrus.Logger) *Service {
	return &Service{
		kafkaClient:    kafkaClient,
		logger:         logger,
		sessions:       make(map[string]*SessionData),
		activeSessions: make(map[string]map[string]map[string]*SessionData),
	}
}

func (s *Service) Start(ctx context.Context) error {
	s.logger.Info("Starting device process service")

	// Subscribe to data processor topic
	return s.kafkaClient.Subscribe(ctx, []string{"internal-lpcap-data-processor"}, s.handleRequest)
}

func (s *Service) handleRequest(data []byte) error {
	var req graphql.CaptureRequest
	if err := json.Unmarshal(data, &req); err != nil {
		s.logger.WithError(err).Error("Failed to unmarshal capture request")
		return err
	}

	s.logger.WithFields(logrus.Fields{
		"session_id": req.SessionID,
		"action":     req.Action,
		"cid":        req.CID,
	}).Info("Received capture request")

	switch req.Action {
	case graphql.ActionStart:
		return s.handleStartRequest(&req)
	case graphql.ActionStop:
		return s.handleStopRequest(&req)
	default:
		s.logger.WithField("action", req.Action).Warn("Unknown action received")
		return nil
	}
}

func (s *Service) handleStartRequest(req *graphql.CaptureRequest) error {
	// Validate session - check for duplicate session/customer/mac combination
	if err := s.validateSessionRequest(req); err != nil {
		s.logger.WithError(err).WithFields(logrus.Fields{
			"session_id": req.SessionID,
			"cid":        req.CID,
			"client_mac": req.ClientMac,
		}).Warn("Session validation failed")

		// Send error response back
		errorResp := &graphql.CaptureResponse{
			CID:       req.CID,
			SessionID: req.SessionID,
			ClientMac: req.ClientMac,
			Context:   req.Context,
			Error: &graphql.ErrorResponse{
				Code:    409, // Conflict
				Message: err.Error(),
			},
		}

		if publishErr := s.publishResponse(errorResp); publishErr != nil {
			s.logger.WithError(publishErr).Error("Failed to publish error response")
		}

		// Return early - do not create or register session
		return nil // Return nil to avoid stopping the service, but don't process the session
	}

	// Create session data
	sessionData := &SessionData{
		SessionID:     req.SessionID,
		CID:           req.CID,
		ClientMac:     req.ClientMac,
		Context:       req.Context,
		IsActive:      true,
		PacketCounter: 1,
		StopChan:      make(chan struct{}),
	}

	// Register session in both tracking maps
	s.registerSession(sessionData)

	// Start the staged response sequence
	go s.sendStagedResponses(sessionData)

	return nil
}

// validateSessionRequest validates if a session can be started based on the business rules
func (s *Service) validateSessionRequest(req *graphql.CaptureRequest) error {
	s.activeSessionsMux.RLock()
	defer s.activeSessionsMux.RUnlock()

	// Check if customer exists in active sessions
	if customerSessions, exists := s.activeSessions[req.CID]; exists {
		// Check if session already exists for this customer
		if sessionMacs, sessionExists := customerSessions[req.SessionID]; sessionExists {
			// Check if there's already a session with the same MAC address
			if _, macExists := sessionMacs[req.ClientMac]; macExists {
				// Case 2: Same customer ID, same session ID, same MAC - should show error
				return fmt.Errorf("PCAP already in progress for customer %s, session %s, MAC %s",
					req.CID, req.SessionID, req.ClientMac)
			}
			// Case 1: Same customer ID, same session ID, different MAC - this should work
			// (This case is allowed, no error)
		}
		// Case 1: Same customer ID, different session ID - this should work
		// Case 3: Same customer ID, different session ID, different MAC - this should work
		// (These cases are allowed, no error)
	}

	// All validation passed - session can be started
	return nil
}

// registerSession adds a session to both tracking maps
func (s *Service) registerSession(sessionData *SessionData) {
	s.sessionsMux.Lock()
	s.sessions[sessionData.SessionID] = sessionData
	s.sessionsMux.Unlock()

	s.activeSessionsMux.Lock()
	defer s.activeSessionsMux.Unlock()

	// Initialize nested maps if they don't exist
	if s.activeSessions[sessionData.CID] == nil {
		s.activeSessions[sessionData.CID] = make(map[string]map[string]*SessionData)
	}
	if s.activeSessions[sessionData.CID][sessionData.SessionID] == nil {
		s.activeSessions[sessionData.CID][sessionData.SessionID] = make(map[string]*SessionData)
	}

	// Register the session
	s.activeSessions[sessionData.CID][sessionData.SessionID][sessionData.ClientMac] = sessionData

	s.logger.WithFields(logrus.Fields{
		"session_id": sessionData.SessionID,
		"cid":        sessionData.CID,
		"client_mac": sessionData.ClientMac,
	}).Info("Session registered successfully")
}

// unregisterSession removes a session from both tracking maps
func (s *Service) unregisterSession(sessionData *SessionData) {
	s.sessionsMux.Lock()
	delete(s.sessions, sessionData.SessionID)
	s.sessionsMux.Unlock()

	s.activeSessionsMux.Lock()
	defer s.activeSessionsMux.Unlock()

	if customerSessions, exists := s.activeSessions[sessionData.CID]; exists {
		if sessionMacs, sessionExists := customerSessions[sessionData.SessionID]; sessionExists {
			delete(sessionMacs, sessionData.ClientMac)

			// Clean up empty maps
			if len(sessionMacs) == 0 {
				delete(customerSessions, sessionData.SessionID)
			}
		}

		// Clean up empty customer map
		if len(customerSessions) == 0 {
			delete(s.activeSessions, sessionData.CID)
		}
	}

	s.logger.WithFields(logrus.Fields{
		"session_id": sessionData.SessionID,
		"cid":        sessionData.CID,
		"client_mac": sessionData.ClientMac,
	}).Info("Session unregistered successfully")
}

func (s *Service) handleStopRequest(req *graphql.CaptureRequest) error {
	s.sessionsMux.RLock()
	sessionData, exists := s.sessions[req.SessionID]
	s.sessionsMux.RUnlock()

	if !exists {
		s.logger.WithField("session_id", req.SessionID).Warn("Stop request for unknown session")
		return nil
	}

	// Send URL response before stopping the session
	url := "http://google.com/"
	stopResp := s.createResponse(sessionData, graphql.ActionStop, nil, nil)
	stopResp.URL = &url

	if err := s.publishResponse(stopResp); err != nil {
		s.logger.WithError(err).Error("Failed to publish STOP response with URL")
	}

	// Stop the session
	sessionData.IsActive = false
	close(sessionData.StopChan)

	// Unregister session from both tracking maps
	s.unregisterSession(sessionData)

	s.logger.WithField("session_id", req.SessionID).Info("Session stopped with URL response")
	return nil
}

func (s *Service) sendStagedResponses(sessionData *SessionData) {
	defer func() {
		sessionData.IsActive = false
		// Unregister session from both tracking maps
		s.unregisterSession(sessionData)
	}()

	// Stage 1: Send START after 3 seconds
	time.Sleep(3 * time.Second)
	if !sessionData.IsActive {
		return
	}

	startResp := s.createResponse(sessionData, graphql.ActionStart, []*graphql.Result{
		{DeviceSerial: "ABC123", Status: graphql.StatusSuccess, Details: "Device initialized"},
		{DeviceSerial: "XYZ456", Status: graphql.StatusSuccess, Details: "Device initialized"},
	}, nil)

	if err := s.publishResponse(startResp); err != nil {
		s.logger.WithError(err).Error("Failed to publish START response")
		return
	}

	// Stage 2: Send CONFIG_ENABLE after another 3 seconds
	time.Sleep(3 * time.Second)
	if !sessionData.IsActive {
		return
	}

	configResp := s.createResponse(sessionData, graphql.ActionConfigEnable, []*graphql.Result{
		{DeviceSerial: "ABC123", Status: graphql.StatusSuccess, Details: "Configuration enabled"},
		{DeviceSerial: "XYZ456", Status: graphql.StatusSuccess, Details: "Configuration enabled"},
	}, nil)

	if err := s.publishResponse(configResp); err != nil {
		s.logger.WithError(err).Error("Failed to publish CONFIG_ENABLE response")
		return
	}

	// Stage 3: Send FLOW_INSTALL after another 3 seconds
	time.Sleep(3 * time.Second)
	if !sessionData.IsActive {
		return
	}

	flowResp := s.createResponse(sessionData, graphql.ActionFlowInstall, []*graphql.Result{
		{DeviceSerial: "ABC123", Status: graphql.StatusSuccess, Details: "Flow installed"},
		{DeviceSerial: "XYZ456", Status: graphql.StatusSuccess, Details: "Flow installed"},
	}, nil)

	if err := s.publishResponse(flowResp); err != nil {
		s.logger.WithError(err).Error("Failed to publish FLOW_INSTALL response")
		return
	}

	// Stage 4: Send PACKET_STREAMING every 5 seconds
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-sessionData.StopChan:
			s.logger.WithField("session_id", sessionData.SessionID).Info("Stopping packet streaming")
			return
		case <-ticker.C:
			if !sessionData.IsActive {
				return
			}

			packetData := s.generateDummyPacketData(sessionData)
			packetResp := s.createResponse(sessionData, graphql.ActionPacketStreaming, nil, packetData)

			if err := s.publishResponse(packetResp); err != nil {
				s.logger.WithError(err).Error("Failed to publish PACKET_STREAMING response")
				return
			}

			sessionData.PacketCounter++
		}
	}
}

func (s *Service) createResponse(sessionData *SessionData, action graphql.Action, results []*graphql.Result, packetData []*graphql.PacketStreamingData) *graphql.CaptureResponse {
	return &graphql.CaptureResponse{
		CID:                 sessionData.CID,
		ClientMac:           sessionData.ClientMac,
		Context:             sessionData.Context,
		SessionID:           sessionData.SessionID,
		Action:              action,
		Results:             results,
		PacketStreamingData: packetData,
	}
}

func (s *Service) generateDummyPacketData(sessionData *SessionData) []*graphql.PacketStreamingData {
	// Generate 1-3 dummy packets
	numPackets := rand.Intn(3) + 1
	packets := make([]*graphql.PacketStreamingData, numPackets)

	for i := 0; i < numPackets; i++ {
		packets[i] = &graphql.PacketStreamingData{
			No:               sessionData.PacketCounter + i,
			Time:             time.Now().Format(time.RFC3339),
			AccessPoint:      fmt.Sprintf("AP-%d", rand.Intn(5)+1),
			Source:           fmt.Sprintf("192.168.1.%d", rand.Intn(254)+1),
			SourcePort:       rand.Intn(65535) + 1024,
			Destination:      fmt.Sprintf("192.168.1.%d", rand.Intn(254)+1),
			DestinationPort:  rand.Intn(65535) + 1024,
			Channel:          rand.Intn(11) + 1,
			ChannelFrequency: 2400.0 + float64(rand.Intn(11)*5),
			Protocol:         []string{"TCP", "UDP", "HTTP", "HTTPS"}[rand.Intn(4)],
			Rssi:             -(rand.Intn(50) + 30), // -30 to -80
			Length:           rand.Intn(1500) + 64,
			FrameType:        []string{"Management", "Control", "Data"}[rand.Intn(3)],
			FrameSubType:     []string{"Beacon", "Probe", "Data", "ACK"}[rand.Intn(4)],
			Bssid:            fmt.Sprintf("AA:BB:CC:DD:EE:%02X", rand.Intn(256)),
		}
	}

	return packets
}

func (s *Service) publishResponse(response *graphql.CaptureResponse) error {
	return s.kafkaClient.Publish("internal-lpcap-device-responses", response)
}

// getActiveSessionsInfo returns debugging information about active sessions
func (s *Service) getActiveSessionsInfo() map[string]interface{} {
	s.activeSessionsMux.RLock()
	defer s.activeSessionsMux.RUnlock()

	info := make(map[string]interface{})

	for customerID, customerSessions := range s.activeSessions {
		customerInfo := make(map[string][]string)
		for sessionID, sessionMacs := range customerSessions {
			macs := make([]string, 0, len(sessionMacs))
			for mac := range sessionMacs {
				macs = append(macs, mac)
			}
			customerInfo[sessionID] = macs
		}
		info[customerID] = customerInfo
	}

	return info
}
