.PHONY: build run test clean docker-build docker-up docker-down

# Build the applications
build:
	@echo "Building Live PCAP Capture System..."
	@mkdir -p bin
	@CGO_ENABLED=0 go build -o bin/graphql-service ./cmd/graphql-service
	@CGO_ENABLED=0 go build -o bin/device-process-service ./cmd/device-process-service
	@echo "Build completed!"

# Run tests
test:
	@echo "Running tests..."
	@go test -v ./tests/...
	@echo "Tests completed!"

# Clean build artifacts
clean:
	@echo "Cleaning build artifacts..."
	@rm -rf bin/
	@echo "Clean completed!"

# Download dependencies
deps:
	@echo "Downloading dependencies..."
	@go mod download
	@go mod tidy

# Docker build
docker-build:
	@echo "Building Docker images..."
	@docker build -f Dockerfile.graphql -t pcap-graphql-service .
	@docker build -f Dockerfile.device -t pcap-device-service .
	@echo "Docker build completed!"

# Docker compose up
docker-up:
	@echo "Starting Docker services..."
	@docker compose -f deploy/docker-compose.yml up -d
	@echo "Services started! Access UI at http://localhost"

# Docker compose down
docker-down:
	@echo "Stopping Docker services..."
	@docker compose -f deploy/docker-compose.yml down
	@echo "Services stopped!"

# Development setup
dev-setup:
	@echo "Setting up development environment..."
	@chmod +x build.sh
	@./build.sh
	@echo "Development setup completed!"

# Format code
fmt:
	@echo "Formatting code..."
	@go fmt ./...
	@echo "Code formatted!"

# Lint code (if golangci-lint is installed)
lint:
	@if command -v golangci-lint >/dev/null 2>&1; then \
		echo "Running linter..."; \
		golangci-lint run; \
		echo "Linting completed!"; \
	else \
		echo "golangci-lint not found, skipping..."; \
	fi

# Generate GraphQL code (if gqlgen is installed)
generate:
	@if command -v gqlgen >/dev/null 2>&1; then \
		echo "Generating GraphQL code..."; \
		gqlgen generate; \
		echo "Code generation completed!"; \
	else \
		echo "gqlgen not found, skipping..."; \
	fi

# Full development workflow
dev: deps fmt build test
	@echo "Development workflow completed!"

# Production build
prod: clean deps build docker-build
	@echo "Production build completed!"

help:
	@echo "Available commands:"
	@echo "  build        - Build the applications"
	@echo "  test         - Run tests"
	@echo "  clean        - Clean build artifacts"
	@echo "  deps         - Download dependencies"
	@echo "  docker-build - Build Docker images"
	@echo "  docker-up    - Start Docker services"
	@echo "  docker-down  - Stop Docker services"
	@echo "  dev-setup    - Setup development environment"
	@echo "  fmt          - Format code"
	@echo "  lint         - Lint code"
	@echo "  generate     - Generate GraphQL code"
	@echo "  dev          - Full development workflow"
	@echo "  prod         - Production build"
	@echo "  help         - Show this help message"
