package graphql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/pcap-system/internal/cache"
	"github.com/pcap-system/internal/kafka"
	"github.com/sirupsen/logrus"
)

// This file will not be regenerated automatically.
//
// It serves as dependency injection for your app, add any dependencies you require here.

// SessionSubscription represents an active session subscription
type SessionSubscription struct {
	SessionID string
	Channel   chan *CaptureResponse
	Context   context.Context
	Cancel    context.CancelFunc
	IsTemp    bool // Track if this is a temporary session waiting for validation
}

// SessionManager manages multiple active sessions
type SessionManager struct {
	sessions map[string]*SessionSubscription
	mutex    sync.RWMutex
}

func NewSessionManager() *SessionManager {
	return &SessionManager{
		sessions: make(map[string]*SessionSubscription),
	}
}

func (sm *SessionManager) AddSession(sessionID string, ch chan *CaptureResponse, ctx context.Context, cancel context.CancelFunc) {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	sm.sessions[sessionID] = &SessionSubscription{
		SessionID: sessionID,
		Channel:   ch,
		Context:   ctx,
		Cancel:    cancel,
		IsTemp:    false,
	}
}

func (sm *SessionManager) AddTempSession(sessionID string, ch chan *CaptureResponse, ctx context.Context, cancel context.CancelFunc) {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	sm.sessions[sessionID] = &SessionSubscription{
		SessionID: sessionID,
		Channel:   ch,
		Context:   ctx,
		Cancel:    cancel,
		IsTemp:    true,
	}
}

func (sm *SessionManager) RemoveSession(sessionKey string) {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	if session, exists := sm.sessions[sessionKey]; exists {
		session.Cancel()
		delete(sm.sessions, sessionKey)
	}
}

func (sm *SessionManager) RemoveSessionWithoutCancel(sessionKey string) {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	if _, exists := sm.sessions[sessionKey]; exists {
		delete(sm.sessions, sessionKey)
	}
}

func (sm *SessionManager) RemoveSessionsByBaseID(sessionID string) {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	removedCount := 0

	// Find and remove all sessions that match the base sessionID
	for sessionKey, session := range sm.sessions {
		// Check if this session key belongs to the sessionID we want to remove
		if len(sessionKey) > len(sessionID) && sessionKey[:len(sessionID)] == sessionID && sessionKey[len(sessionID)] == ':' {
			session.Cancel()
			delete(sm.sessions, sessionKey)
			removedCount++
		}
	}
}

func (sm *SessionManager) RemoveNewestSessionForBaseID(sessionID string) {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	var newestSessionKey string
	var newestTimestamp int64 = 0

	// Find the newest session (highest timestamp) that matches the base sessionID
	for sessionKey := range sm.sessions {
		// Check if this session key belongs to the sessionID we're looking for
		if len(sessionKey) > len(sessionID) && sessionKey[:len(sessionID)] == sessionID && sessionKey[len(sessionID)] == ':' {
			// Extract timestamp from session key (format: sessionID:timestamp)
			timestampStr := sessionKey[len(sessionID)+1:] // Skip "sessionID:"
			if timestamp, err := parseTimestamp(timestampStr); err == nil {
				if timestamp > newestTimestamp {
					newestTimestamp = timestamp
					newestSessionKey = sessionKey
				}
			}
		}
	}

	// Remove only the newest session (which should be the duplicate)
	if newestSessionKey != "" {
		if session, exists := sm.sessions[newestSessionKey]; exists {
			session.Cancel()
			delete(sm.sessions, newestSessionKey)
		}
	}
}

// Helper function to parse timestamp from session key
func parseTimestamp(timestampStr string) (int64, error) {
	// The timestamp is in nanoseconds format from time.Now().UnixNano()
	var timestamp int64
	for _, char := range timestampStr {
		if char >= '0' && char <= '9' {
			timestamp = timestamp*10 + int64(char-'0')
		} else {
			// Non-numeric character found, return error
			return 0, fmt.Errorf("invalid timestamp format")
		}
	}
	return timestamp, nil
}

func (sm *SessionManager) SendErrorToTempSessionsAndRemove(sessionID string, response *CaptureResponse) {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	fmt.Printf("DEBUG: SendErrorToTempSessionsAndRemove called for sessionID=%s\n", sessionID)

	// Find and remove only temporary sessions that match the base sessionID
	for sessionKey, session := range sm.sessions {
		// Check if this session key belongs to the sessionID we're looking for
		if len(sessionKey) > len(sessionID) && sessionKey[:len(sessionID)] == sessionID && sessionKey[len(sessionID)] == ':' {
			fmt.Printf("DEBUG: Found matching session %s, isTemp=%t\n", sessionKey, session.IsTemp)

			// Only send error to and remove temporary sessions (sessions in validation phase)
			if session.IsTemp {
				fmt.Printf("DEBUG: Sending 409 error to temp session %s and removing\n", sessionKey)
				// Send error message to temp session
				select {
				case session.Channel <- response:
					fmt.Printf("DEBUG: Successfully sent 409 error to temp session %s\n", sessionKey)
				default:
					fmt.Printf("DEBUG: Channel full for temp session %s, but still removing\n", sessionKey)
				}
				// Remove the temporary session
				session.Cancel()
				delete(sm.sessions, sessionKey)
				fmt.Printf("DEBUG: Removed temp session %s from session manager\n", sessionKey)
			} else {
				fmt.Printf("DEBUG: Session %s is not temp, keeping active\n", sessionKey)
			}
		}
	}

	fmt.Printf("DEBUG: SendErrorToTempSessionsAndRemove completed\n")
}

func (sm *SessionManager) SendToTempSession(sessionID string, response *CaptureResponse) {
	sm.mutex.RLock()
	defer sm.mutex.RUnlock()

	// Find temp sessions that match the sessionID and send validation response
	for sessionKey, session := range sm.sessions {
		// Check if this session key belongs to the sessionID we're looking for
		if len(sessionKey) > len(sessionID) && sessionKey[:len(sessionID)] == sessionID && sessionKey[len(sessionID)] == ':' {
			fmt.Printf("DEBUG: SendToTempSession - sessionKey=%s, isTemp=%t, action=%s\n", sessionKey, session.IsTemp, response.Action)

			// Only send to temporary sessions (sessions in validation phase)
			if session.IsTemp {
				select {
				case session.Channel <- response:
					fmt.Printf("DEBUG: Successfully sent validation response %s to temp sessionKey=%s\n", response.Action, sessionKey)
				default:
					fmt.Printf("DEBUG: Channel full, dropped validation response %s for temp sessionKey=%s\n", response.Action, sessionKey)
				}
			} else {
				fmt.Printf("DEBUG: Skipping non-temp session %s for validation action %s\n", sessionKey, response.Action)
			}
		}
	}
}

func (sm *SessionManager) SendToSession(sessionID string, response *CaptureResponse) {
	sm.mutex.RLock()
	defer sm.mutex.RUnlock()

	// Find all sessions that match the sessionID (could be multiple with unique keys)
	for sessionKey, session := range sm.sessions {
		// Check if this session key belongs to the sessionID we're looking for
		if len(sessionKey) > len(sessionID) && sessionKey[:len(sessionID)] == sessionID && sessionKey[len(sessionID)] == ':' {
			fmt.Printf("DEBUG: SendToSession - sessionKey=%s, isTemp=%t, action=%s\n", sessionKey, session.IsTemp, response.Action)

			// Only send to non-temporary sessions (validated active sessions)
			if !session.IsTemp {
				// Simple non-blocking send - don't check context here
				// The context is managed by the session goroutine itself
				select {
				case session.Channel <- response:
					fmt.Printf("DEBUG: Successfully sent %s to sessionKey=%s\n", response.Action, sessionKey)
				default:
					fmt.Printf("DEBUG: Channel full, dropped %s for sessionKey=%s\n", response.Action, sessionKey)
				}
			} else {
				fmt.Printf("DEBUG: Skipping temp session %s for action %s\n", sessionKey, response.Action)
			}
		}
	}
}

func (sm *SessionManager) GetAllSessions() []string {
	sm.mutex.RLock()
	defer sm.mutex.RUnlock()

	sessions := make([]string, 0, len(sm.sessions))
	for sessionID := range sm.sessions {
		sessions = append(sessions, sessionID)
	}
	return sessions
}

type Resolver struct {
	kafkaClient    *kafka.Client
	cacheClient    *cache.Client
	logger         *logrus.Logger
	sessionManager *SessionManager
	kafkaStarted   sync.Once
}

func NewResolver(kafkaClient *kafka.Client, cacheClient *cache.Client, logger *logrus.Logger) *Resolver {
	resolver := &Resolver{
		kafkaClient:    kafkaClient,
		cacheClient:    cacheClient,
		logger:         logger,
		sessionManager: NewSessionManager(),
	}

	// Start the shared Kafka consumer once
	resolver.kafkaStarted.Do(func() {
		go resolver.startSharedKafkaConsumer()
	})

	return resolver
}

// startSharedKafkaConsumer starts a single Kafka consumer that distributes messages to all active sessions
func (r *Resolver) startSharedKafkaConsumer() {
	r.logger.Info("Starting shared Kafka consumer for session management")

	ctx := context.Background()
	responseCh := make(chan []byte, 100) // Larger buffer for multiple sessions

	go func() {
		r.kafkaClient.Subscribe(ctx, []string{"internal-lpcap-device-responses"}, func(data []byte) error {
			select {
			case responseCh <- data:
			default:
				r.logger.Warn("Response channel full, dropping message")
			}
			return nil
		})
	}()

	for data := range responseCh {
		var resp CaptureResponse
		if err := json.Unmarshal(data, &resp); err != nil {
			r.logger.WithError(err).Error("Failed to unmarshal Kafka response")
			continue
		}

		// Check if this is an error response
		if resp.Error != nil {
			r.logger.WithFields(logrus.Fields{
				"session_id": resp.SessionID,
				"error_code": resp.Error.Code,
				"error_msg":  resp.Error.Message,
			}).Info("Received error response, terminating session")

			// For validation errors (like Case 2), we need to be more careful
			// We should only send error to sessions that are still in temp validation phase
			if resp.SessionID != "" {
				if resp.Error.Code == 409 {
					// This is a duplicate session error - send error only to temp sessions and remove them
					r.sessionManager.SendErrorToTempSessionsAndRemove(resp.SessionID, &resp)
				} else {
					// For other errors, send to all sessions and remove all
					r.sessionManager.SendToSession(resp.SessionID, &resp)
					r.sessionManager.RemoveSessionsByBaseID(resp.SessionID)
				}
			}
			continue
		}

		// Send all responses (including START, PACKET_STREAMING, etc.) to the session
		if resp.SessionID != "" {
			r.logger.WithFields(logrus.Fields{
				"session_id": resp.SessionID,
				"action":     resp.Action,
			}).Debug("Forwarding response to session")

			fmt.Printf("DEBUG: About to call SendToTempSession for sessionID=%s, action=%s\n", resp.SessionID, resp.Action)
			// Send to temp sessions for validation (first successful response)
			r.sessionManager.SendToTempSession(resp.SessionID, &resp)

			fmt.Printf("DEBUG: About to call SendToSession for sessionID=%s, action=%s\n", resp.SessionID, resp.Action)
			// Send to active sessions for ongoing communication
			r.sessionManager.SendToSession(resp.SessionID, &resp)
		}
	}
}

// Using generated types from models.go

func (r *Resolver) validateCaptureRequest(req *CaptureRequestInput) error {
	if req.CID == "" {
		return errors.New("cid is mandatory")
	}
	if req.SessionID == "" {
		return errors.New("session_id is mandatory")
	}
	if req.StartTimestamp == 0 {
		return errors.New("start_timestamp is mandatory")
	}
	if req.DeviceType == DeviceTypeDeviceTypeUnspecified {
		return errors.New("device_type is mandatory")
	}
	if req.Action == ActionActionUnspecified {
		return errors.New("action is mandatory")
	}
	if req.ClientMac == "" {
		return errors.New("client_mac is mandatory")
	}
	if req.Context == ContextContextUnspecified {
		return errors.New("context is mandatory")
	}

	return nil
}

func (r *Resolver) checkSessionLimit(ctx context.Context, sessionID string) error {
	count, err := r.cacheClient.IncrementSessionCounter(ctx, sessionID)
	if err != nil {
		return err
	}

	if count > 10 {
		r.cacheClient.DecrementSessionCounter(ctx, sessionID)
		return fmt.Errorf("session limit exceeded")
	}

	return nil
}

func (r *Resolver) convertToProtoRequest(req *CaptureRequestInput) *CaptureRequest {
	protoReq := &CaptureRequest{
		CID:            req.CID,
		SessionID:      req.SessionID,
		StartTimestamp: req.StartTimestamp,
		DeviceType:     req.DeviceType,
		Action:         req.Action,
		ClientMac:      req.ClientMac,
		Context:        req.Context,
	}

	if req.CaptureOptions != nil {
		protoReq.CaptureOptions = &CaptureOptions{
			Source:         req.CaptureOptions.Source,
			InterfaceType:  req.CaptureOptions.InterfaceType,
			FrequencyBands: req.CaptureOptions.FrequencyBands,
			Clients:        req.CaptureOptions.Clients,
			Wlans:          req.CaptureOptions.Wlans,
			PortNo:         req.CaptureOptions.PortNo,
		}

		if req.CaptureOptions.Filter != nil {
			protoReq.CaptureOptions.Filter = &CaptureFilter{
				QuickFilters:      req.CaptureOptions.Filter.QuickFilters,
				FilterExpressions: req.CaptureOptions.Filter.FilterExpressions,
			}
		}

		if req.CaptureOptions.Limit != nil {
			protoReq.CaptureOptions.Limit = &CaptureLimit{
				NoOfPackets:      req.CaptureOptions.Limit.NoOfPackets,
				BytesPerPacket:   req.CaptureOptions.Limit.BytesPerPacket,
				DurationInSecond: req.CaptureOptions.Limit.DurationInSecond,
			}
		}
	}

	return protoReq
}

func (r *Resolver) convertFromProtoResponse(resp *CaptureResponse) *CaptureResponse {
	gqlResp := &CaptureResponse{
		CID:       resp.CID,
		ClientMac: resp.ClientMac,
		Context:   resp.Context,
		SessionID: resp.SessionID,
		Action:    resp.Action,
		URL:       resp.URL,
	}

	if resp.Results != nil {
		gqlResp.Results = make([]*Result, len(resp.Results))
		for i, result := range resp.Results {
			gqlResp.Results[i] = &Result{
				DeviceSerial: result.DeviceSerial,
				Status:       result.Status,
				Details:      result.Details,
			}
		}
	}

	if resp.PacketStreamingData != nil {
		gqlResp.PacketStreamingData = make([]*PacketStreamingData, len(resp.PacketStreamingData))
		for i, pkt := range resp.PacketStreamingData {
			gqlResp.PacketStreamingData[i] = &PacketStreamingData{
				No:               pkt.No,
				Time:             pkt.Time,
				AccessPoint:      pkt.AccessPoint,
				Source:           pkt.Source,
				SourcePort:       pkt.SourcePort,
				Destination:      pkt.Destination,
				DestinationPort:  pkt.DestinationPort,
				Channel:          pkt.Channel,
				ChannelFrequency: pkt.ChannelFrequency,
				Protocol:         pkt.Protocol,
				Rssi:             pkt.Rssi,
				Length:           pkt.Length,
				FrameType:        pkt.FrameType,
				FrameSubType:     pkt.FrameSubType,
				Bssid:            pkt.Bssid,
			}
		}
	}

	if resp.Error != nil {
		gqlResp.Error = &ErrorResponse{
			Code:    resp.Error.Code,
			Message: resp.Error.Message,
		}
	}

	return gqlResp
}

// Subscription resolver
func (r *Resolver) CaptureData(ctx context.Context, request CaptureRequestInput) (<-chan *CaptureResponse, error) {
	// Validate request
	if err := r.validateCaptureRequest(&request); err != nil {
		r.logger.WithError(err).Error("Invalid capture request")
		return nil, err
	}

	// Check session limit
	if err := r.checkSessionLimit(ctx, request.SessionID); err != nil {
		r.logger.WithError(err).Error("Session limit check failed")
		errorResp := &CaptureResponse{
			Error: &ErrorResponse{
				Code:    429,
				Message: "Session limit exceeded",
			},
		}

		ch := make(chan *CaptureResponse, 1)
		ch <- errorResp
		close(ch)
		return ch, nil
	}

	// Create response channel for this session
	ch := make(chan *CaptureResponse, 10)
	// Use background context for session, not the request context
	// This prevents the session from being cancelled when the HTTP request completes
	sessionCtx, cancel := context.WithCancel(context.Background())
	// Create unique session key to avoid collisions between duplicate sessions
	sessionKey := fmt.Sprintf("%s:%d", request.SessionID, time.Now().UnixNano())

	go func() {
		defer func() {
			// Clean up session from manager and cache
			r.sessionManager.RemoveSession(sessionKey)
			// Use background context for cleanup to avoid cancellation issues
			r.cacheClient.DecrementSessionCounter(context.Background(), request.SessionID)
			close(ch) // Close the channel when the goroutine exits
		}()

		// Set session timer using background context
		r.cacheClient.SetSessionTimer(context.Background(), request.SessionID, 5*time.Minute)

		// Convert and publish request to Kafka FIRST, without registering session yet
		protoReq := r.convertToProtoRequest(&request)

		if err := r.kafkaClient.Publish("internal-lpcap-data-processor", protoReq); err != nil {
			r.logger.WithError(err).Error("Failed to publish request to Kafka")
			ch <- &CaptureResponse{
				Error: &ErrorResponse{
					Code:    500,
					Message: "Internal server error",
				},
			}
			return
		}

		// Create a temporary channel to listen for the first response
		tempCh := make(chan *CaptureResponse, 5)
		r.sessionManager.AddTempSession(sessionKey, tempCh, sessionCtx, cancel)

		// Wait for the first response to see if it's an error
		select {
		case firstResponse := <-tempCh:
			if firstResponse.Error != nil {
				// Validation failed - send error and exit immediately
				r.logger.WithFields(logrus.Fields{
					"session_id": request.SessionID,
					"error_code": firstResponse.Error.Code,
					"error_msg":  firstResponse.Error.Message,
				}).Info("Session validation failed, exiting goroutine")
				r.sessionManager.RemoveSession(sessionKey)
				ch <- firstResponse
				return
			}

			// Validation passed - now register with the real channel and continue
			r.sessionManager.RemoveSessionWithoutCancel(sessionKey)         // Remove temp registration without cancelling context
			r.sessionManager.AddSession(sessionKey, ch, sessionCtx, cancel) // Add real registration

			// Send the first successful response
			ch <- firstResponse
		case <-sessionCtx.Done():
			// Context cancelled before we got first response
			r.logger.WithField("session_id", request.SessionID).Info("Session context cancelled during validation - exiting goroutine")
			r.sessionManager.RemoveSession(sessionKey)
			return
		case <-time.After(10 * time.Second):
			// Timeout waiting for validation response
			r.logger.WithField("session_id", request.SessionID).Warn("Timeout waiting for validation response - exiting goroutine")
			r.sessionManager.RemoveSession(sessionKey)
			ch <- &CaptureResponse{
				Error: &ErrorResponse{
					Code:    408,
					Message: "Validation timeout",
				},
			}
			return
		}

		r.logger.WithFields(logrus.Fields{
			"session_id": request.SessionID,
			"cid":        request.CID,
			"action":     request.Action,
		}).Info("Session validation successful, registered with session manager")

		// Continue listening for more responses from the device service
		// This goroutine will keep running to handle CONFIG_ENABLE, FLOW_INSTALL, and PACKET_STREAMING

		// Start session timer
		sessionTimer := time.NewTimer(5 * time.Minute)
		defer sessionTimer.Stop()

		r.logger.WithField("session_id", request.SessionID).Info("About to enter select statement for session timeout/cancellation")

		// Continue listening for more responses while waiting for session timeout or context cancellation
		for {
			select {
			case response := <-ch:
				// Received another response from device service, forward it to the client
				// This happens when device service sends CONFIG_ENABLE, FLOW_INSTALL, PACKET_STREAMING, etc.
				r.logger.WithFields(logrus.Fields{
					"session_id": request.SessionID,
					"action":     response.Action,
				}).Info("Forwarding additional response to client")
				// The channel write was already done by SendToSession, just continue listening
			case <-sessionCtx.Done():
				r.logger.WithField("session_id", request.SessionID).Info("Session context cancelled - exiting goroutine")
				return
			case <-sessionTimer.C:
				r.logger.WithField("session_id", request.SessionID).Info("Session timeout reached")
				// Session timeout - send STOP and final URL
				stopReq := *protoReq
				stopReq.Action = ActionStop
				r.kafkaClient.Publish("internal-lpcap-data-processor", &stopReq)

				url := "http://google.com/"
				finalResp := &CaptureResponse{
					SessionID: request.SessionID,
					URL:       &url,
				}
				ch <- finalResp
				r.logger.WithField("session_id", request.SessionID).Info("Session timeout completed - exiting goroutine")
				return
			}
		}
	}()

	return ch, nil
}
