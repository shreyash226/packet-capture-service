package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"github.com/sirupsen/logrus"

	"github.com/pcap-system/internal/device"
	"github.com/pcap-system/internal/kafka"
)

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

	// Initialize Kafka client
	kafkaConfig := kafka.Config{
		Brokers: kafka.ParseBrokers(getEnv("KAFKA_BROKERS", "localhost:9092")),
		GroupID: "device-process-service",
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

	// Create device service
	deviceService := device.NewService(kafkaClient, logger)

	// Create context for graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start device service in a goroutine
	go func() {
		if err := deviceService.Start(ctx); err != nil {
			logger.Error("Device service error:", err)
		}
	}()

	logger.Info("Device process service started")

	// Wait for interrupt signal to gracefully shut down the service
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("Shutting down device process service...")
	cancel()

	logger.Info("Device process service exited")
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
