package graphql

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

// Mock Kafka Client
type MockKafkaClient struct {
	mock.Mock
}

func (m *MockKafkaClient) Publish(topic string, message interface{}) error {
	args := m.Called(topic, message)
	return args.Error(0)
}

func (m *MockKafkaClient) Subscribe(ctx context.Context, topics []string, handler func([]byte) error) error {
	args := m.Called(ctx, topics, handler)
	return args.Error(0)
}

func (m *MockKafkaClient) Close() error {
	args := m.Called()
	return args.Error(0)
}

// Mock Cache Client
type MockCacheClient struct {
	mock.Mock
	sessionCounters map[string]int
}

func NewMockCacheClient() *MockCacheClient {
	return &MockCacheClient{
		sessionCounters: make(map[string]int),
	}
}

func (m *MockCacheClient) IncrementSessionCounter(ctx context.Context, sessionID string) (int, error) {
	m.sessionCounters[sessionID]++
	args := m.Called(ctx, sessionID)
	return m.sessionCounters[sessionID], args.Error(0)
}

func (m *MockCacheClient) DecrementSessionCounter(ctx context.Context, sessionID string) error {
	if m.sessionCounters[sessionID] > 0 {
		m.sessionCounters[sessionID]--
	}
	args := m.Called(ctx, sessionID)
	return args.Error(0)
}

func (m *MockCacheClient) SetSessionTimer(ctx context.Context, sessionID string, duration time.Duration) error {
	args := m.Called(ctx, sessionID, duration)
	return args.Error(0)
}

func (m *MockCacheClient) DeleteSessionTimer(ctx context.Context, sessionID string) error {
	args := m.Called(ctx, sessionID)
	return args.Error(0)
}

func TestValidateCaptureRequest(t *testing.T) {
	resolver := &Resolver{}

	tests := []struct {
		name    string
		request CaptureRequestInput
		wantErr bool
		errMsg  string
	}{
		{
			name: "valid request",
			request: CaptureRequestInput{
				CID:            "test-cid",
				SessionID:      "test-session",
				StartTimestamp: 1234567890,
				DeviceType:     DeviceTypeIap,
				Action:         ActionStart,
				ClientMac:      "AA:BB:CC:DD:EE:FF",
				Context:        ContextSiteContext,
			},
			wantErr: false,
		},
		{
			name: "missing cid",
			request: CaptureRequestInput{
				SessionID:      "test-session",
				StartTimestamp: 1234567890,
				DeviceType:     DeviceTypeIap,
				Action:         ActionStart,
				ClientMac:      "AA:BB:CC:DD:EE:FF",
				Context:        ContextSiteContext,
			},
			wantErr: true,
			errMsg:  "cid is mandatory",
		},
		{
			name: "missing session_id",
			request: CaptureRequestInput{
				CID:            "test-cid",
				StartTimestamp: 1234567890,
				DeviceType:     DeviceTypeIap,
				Action:         ActionStart,
				ClientMac:      "AA:BB:CC:DD:EE:FF",
				Context:        ContextSiteContext,
			},
			wantErr: true,
			errMsg:  "session_id is mandatory",
		},
		{
			name: "invalid device type",
			request: CaptureRequestInput{
				CID:            "test-cid",
				SessionID:      "test-session",
				StartTimestamp: 1234567890,
				DeviceType:     DeviceTypeDeviceTypeUnspecified,
				Action:         ActionStart,
				ClientMac:      "AA:BB:CC:DD:EE:FF",
				Context:        ContextSiteContext,
			},
			wantErr: true,
			errMsg:  "device_type is mandatory",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := resolver.validateCaptureRequest(&tt.request)

			if tt.wantErr {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), tt.errMsg)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestConvertToProtoRequest(t *testing.T) {
	resolver := &Resolver{}

	input := &CaptureRequestInput{
		CID:            "test-cid",
		SessionID:      "test-session",
		StartTimestamp: 1234567890,
		DeviceType:     DeviceTypeIap,
		Action:         ActionStart,
		ClientMac:      "AA:BB:CC:DD:EE:FF",
		Context:        ContextSiteContext,
		CaptureOptions: &CaptureOptionsInput{
			Source:         stringPtr("test-source"),
			InterfaceType:  stringPtr("wifi"),
			FrequencyBands: []string{"2.4GHz", "5GHz"},
			Clients:        []string{"client1", "client2"},
			Wlans:          []string{"wlan1", "wlan2"},
			PortNo:         intPtr(8080),
			Filter: &CaptureFilterInput{
				QuickFilters:      []string{"tcp", "http"},
				FilterExpressions: []string{"src port 80"},
			},
			Limit: &CaptureLimit{
				NoOfPackets:      intPtr(1000),
				BytesPerPacket:   intPtr(1500),
				DurationInSecond: intPtr(300),
			},
		},
	}

	result := resolver.convertToProtoRequest(input)

	assert.Equal(t, "test-cid", result.CID)
	assert.Equal(t, "test-session", result.SessionID)
	assert.Equal(t, 1234567890, result.StartTimestamp)
	assert.Equal(t, DeviceTypeIap, result.DeviceType)
	assert.Equal(t, ActionStart, result.Action)
	assert.Equal(t, "AA:BB:CC:DD:EE:FF", result.ClientMac)
	assert.Equal(t, ContextSiteContext, result.Context)

	assert.NotNil(t, result.CaptureOptions)
	assert.Equal(t, stringPtr("test-source"), result.CaptureOptions.Source)
	assert.Equal(t, stringPtr("wifi"), result.CaptureOptions.InterfaceType)
	assert.Equal(t, []string{"2.4GHz", "5GHz"}, result.CaptureOptions.FrequencyBands)
	assert.Equal(t, []string{"client1", "client2"}, result.CaptureOptions.Clients)
	assert.Equal(t, []string{"wlan1", "wlan2"}, result.CaptureOptions.Wlans)
	assert.Equal(t, intPtr(8080), result.CaptureOptions.PortNo)

	assert.NotNil(t, result.CaptureOptions.Filter)
	assert.Equal(t, []string{"tcp", "http"}, result.CaptureOptions.Filter.QuickFilters)
	assert.Equal(t, []string{"src port 80"}, result.CaptureOptions.Filter.FilterExpressions)

	assert.NotNil(t, result.CaptureOptions.Limit)
	assert.Equal(t, intPtr(1000), result.CaptureOptions.Limit.NoOfPackets)
	assert.Equal(t, intPtr(1500), result.CaptureOptions.Limit.BytesPerPacket)
	assert.Equal(t, intPtr(300), result.CaptureOptions.Limit.DurationInSecond)
}

func TestSessionLimitCheck(t *testing.T) {
	mockCache := NewMockCacheClient()
	resolver := &Resolver{cacheClient: mockCache}

	sessionID := "test-session"

	// Test successful increment (under limit)
	mockCache.On("IncrementSessionCounter", mock.Anything, sessionID).Return(5, nil).Once()
	err := resolver.checkSessionLimit(context.Background(), sessionID)
	assert.NoError(t, err)

	// Test limit exceeded
	mockCache.On("IncrementSessionCounter", mock.Anything, sessionID).Return(11, nil).Once()
	mockCache.On("DecrementSessionCounter", mock.Anything, sessionID).Return(nil).Once()
	err = resolver.checkSessionLimit(context.Background(), sessionID)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "session limit exceeded")

	mockCache.AssertExpectations(t)
}

// Helper functions
func stringPtr(s string) *string {
	return &s
}

func intPtr(i int) *int {
	return &i
}
