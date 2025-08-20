package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
	"github.com/joho/godotenv"
	"github.com/sirupsen/logrus"

	"github.com/pcap-system/internal/cache"
	"github.com/pcap-system/internal/graphql"
	"github.com/pcap-system/internal/kafka"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true // Allow all origins for development
	},
	Subprotocols: []string{"graphql-ws"},
}

func main() {
	// Load environment variables
	if err := godotenv.Load(); err != nil {
		log.Printf("Warning: .env file not found: %v", err)
	}

	// Setup logger
	logger := logrus.New()
	logLevel := os.Getenv("LOG_LEVEL")
	if logLevel == "" {
		logLevel = "info"
	}

	level, err := logrus.ParseLevel(logLevel)
	if err != nil {
		logger.Fatal("Invalid log level:", err)
	}
	logger.SetLevel(level)

	// Initialize Redis cache client
	cacheConfig := cache.Config{
		Addr:     getEnv("REDIS_ADDR", "localhost:6379"),
		Password: getEnv("REDIS_PASSWORD", ""),
		DB:       0,
	}

	cacheClient := cache.NewClient(cacheConfig, logger)

	// Test Redis connection
	ctx := context.Background()
	if err := cacheClient.Ping(ctx); err != nil {
		logger.Fatal("Failed to connect to Redis:", err)
	}
	logger.Info("Connected to Redis successfully")

	// Initialize Kafka client with retries
	kafkaConfig := kafka.Config{
		Brokers: kafka.ParseBrokers(getEnv("KAFKA_BROKERS", "localhost:9092")),
		GroupID: "graphql-service",
	}

	var kafkaClient *kafka.Client

	// Retry Kafka connection with backoff
	maxRetries := 10
	for i := 0; i < maxRetries; i++ {
		var kafkaErr error
		kafkaClient, kafkaErr = kafka.NewClient(kafkaConfig, logger)
		if kafkaErr == nil {
			break
		}

		if i == maxRetries-1 {
			logger.Fatal("Failed to create Kafka client after max retries:", kafkaErr)
		}

		waitTime := time.Duration((i+1)*2) * time.Second
		logger.WithFields(logrus.Fields{
			"attempt":     i + 1,
			"max_retries": maxRetries,
			"wait_time":   waitTime,
		}).Warn("Failed to connect to Kafka, retrying...")

		time.Sleep(waitTime)
	}

	defer kafkaClient.Close()
	logger.Info("Kafka client initialized successfully")

	// Create GraphQL resolver
	resolver := graphql.NewResolver(kafkaClient, cacheClient, logger)

	// Setup HTTP routes
	mux := http.NewServeMux()
	mux.HandleFunc("/", serveUI)
	mux.HandleFunc("/query", handleWebSocket(resolver, logger))
	mux.HandleFunc("/health", healthCheck)

	// Setup HTTP server
	port := getEnv("GRAPHQL_PORT", "8080")
	server := &http.Server{
		Addr:    ":" + port,
		Handler: mux,
	}

	// Start server in a goroutine
	go func() {
		logger.Infof("GraphQL server starting on port %s", port)
		logger.Info("UI available at http://localhost:" + port + "/")
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatal("Server failed to start:", err)
		}
	}()

	// Wait for interrupt signal to gracefully shut down the server
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("Shutting down server...")

	// Graceful shutdown
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Error("Server forced to shutdown:", err)
	}

	logger.Info("Server exited")
}

func serveUI(w http.ResponseWriter, r *http.Request) {
	http.ServeFile(w, r, "web/ui/index.html")
}

func healthCheck(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("healthy"))
}

func handleWebSocket(resolver *graphql.Resolver, logger *logrus.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			logger.WithError(err).Error("WebSocket upgrade failed")
			return
		}
		defer conn.Close()

		logger.Info("WebSocket connection established")

		// Handle WebSocket messages
		for {
			var msg map[string]interface{}
			err := conn.ReadJSON(&msg)
			if err != nil {
				if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
					logger.WithError(err).Error("WebSocket error")
				} else {
					logger.Debug("WebSocket connection closed")
				}
				break
			}

			msgType, ok := msg["type"].(string)
			if !ok {
				logger.Warn("Message type not found")
				continue
			}

			logger.WithField("type", msgType).Debug("Received WebSocket message")

			switch msgType {
			case "connection_init":
				response := map[string]string{"type": "connection_ack"}
				if err := conn.WriteJSON(response); err != nil {
					logger.WithError(err).Error("Failed to send connection_ack")
					return
				}
				logger.Debug("Connection acknowledged")

			case "start":
				go handleSubscription(conn, msg, resolver, logger)

			case "stop":
				logger.Info("Stop message received")
				return

			default:
				logger.WithField("type", msgType).Warn("Unknown message type")
			}
		}
	}
}

func handleSubscription(conn *websocket.Conn, msg map[string]interface{}, resolver *graphql.Resolver, logger *logrus.Logger) {
	defer func() {
		if r := recover(); r != nil {
			logger.WithField("panic", r).Error("Panic in subscription handler")
		}
	}()

	payload, ok := msg["payload"].(map[string]interface{})
	if !ok {
		logger.Error("Invalid payload structure")
		conn.WriteJSON(map[string]interface{}{
			"type":    "error",
			"payload": map[string]string{"message": "Invalid payload structure"},
		})
		return
	}

	variables, ok := payload["variables"].(map[string]interface{})
	if !ok {
		logger.Error("Invalid variables structure")
		conn.WriteJSON(map[string]interface{}{
			"type":    "error",
			"payload": map[string]string{"message": "Invalid variables structure"},
		})
		return
	}

	request, ok := variables["request"].(map[string]interface{})
	if !ok {
		logger.Error("Invalid request structure")
		conn.WriteJSON(map[string]interface{}{
			"type":    "error",
			"payload": map[string]string{"message": "Invalid request structure"},
		})
		return
	}

	// Convert request to CaptureRequestInput
	requestBytes, err := json.Marshal(request)
	if err != nil {
		logger.WithError(err).Error("Failed to marshal request")
		conn.WriteJSON(map[string]interface{}{
			"type":    "error",
			"payload": map[string]string{"message": "Failed to process request"},
		})
		return
	}

	var captureRequest graphql.CaptureRequestInput
	if err := json.Unmarshal(requestBytes, &captureRequest); err != nil {
		logger.WithError(err).Error("Failed to unmarshal request")
		conn.WriteJSON(map[string]interface{}{
			"type":    "error",
			"payload": map[string]string{"message": "Invalid request format"},
		})
		return
	}

	logger.WithFields(logrus.Fields{
		"session_id": captureRequest.SessionID,
		"cid":        captureRequest.CID,
		"action":     captureRequest.Action,
	}).Info("Starting capture subscription")

	// Start the capture subscription
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)

	responseCh, err := resolver.CaptureData(ctx, captureRequest)
	if err != nil {
		cancel() // Only cancel if there was an error starting
		logger.WithError(err).Error("Failed to start capture")
		conn.WriteJSON(map[string]interface{}{
			"type": "error",
			"payload": map[string]interface{}{
				"message": err.Error(),
			},
		})
		return
	}

	// Stream responses
	go func() {
		defer cancel() // Cancel when the streaming goroutine exits
		for {
			select {
			case <-ctx.Done():
				conn.WriteJSON(map[string]string{"type": "complete"})
				return
			case response := <-responseCh:
				if response == nil {
					conn.WriteJSON(map[string]string{"type": "complete"})
					return
				}

				err := conn.WriteJSON(map[string]interface{}{
					"type": "data",
					"payload": map[string]interface{}{
						"data": map[string]interface{}{
							"captureData": response,
						},
					},
				})

				if err != nil {
					logger.WithError(err).Error("Failed to send WebSocket message")
					return
				}

				// If we have a URL, this is the final message
				if response.URL != nil && *response.URL != "" {
					conn.WriteJSON(map[string]string{"type": "complete"})
					return
				}
			}
		}
	}()
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
