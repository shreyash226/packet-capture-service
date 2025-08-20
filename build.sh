#!/bin/bash

# Build and initialization script for Live PCAP Capture System

set -e

echo "🚀 Live PCAP Capture System - Build Script"
echo "============================================"

# Check if Go is installed
if ! command -v go &> /dev/null; then
    echo "❌ Go is not installed. Please install Go 1.23.0 or later."
    exit 1
fi

# Check Go version
GO_VERSION=$(go version | cut -d' ' -f3 | sed 's/go//')
echo "✅ Go version: $GO_VERSION"

# Initialize Go modules and download dependencies
echo "📦 Downloading dependencies..."
go mod tidy

# Initialize protobuf if needed
if command -v protoc &> /dev/null; then
    echo "📝 Generating protobuf files..."
    mkdir -p pkg/proto
    protoc --go_out=pkg/proto --go_opt=paths=source_relative proto/*.proto || echo "⚠️  Protoc failed, continuing without generated files"
fi

# Build services
echo "🏗️  Building GraphQL service..."
CGO_ENABLED=0 go build -o bin/graphql-service ./cmd/graphql-service

echo "🏗️  Building Device Process service..."
CGO_ENABLED=0 go build -o bin/device-process-service ./cmd/device-process-service

echo "✅ Build completed successfully!"
echo ""
echo "Next steps:"
echo "1. Start Docker services: docker compose -f deploy/docker-compose.yml up -d"
echo "2. Access the UI at: http://localhost"
echo "3. GraphQL Playground: http://localhost:8080/"
echo "4. Kafka UI: http://localhost:8090"
echo ""
echo "To run services locally without Docker:"
echo "- Set environment variables from .env file"
echo "- Start Redis and Kafka services"
echo "- Run: ./bin/graphql-service"
echo "- Run: ./bin/device-process-service"
