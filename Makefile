APP_NAME := notification-service
BINARY := bin/$(APP_NAME)
CMD_PATH := ./cmd/server

.PHONY: help build run test test-race cover vet fmt lint docker-up docker-down clean

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

build: ## Build server binary
	@mkdir -p bin
	go build -o $(BINARY) $(CMD_PATH)

run: ## Run server locally
	go run $(CMD_PATH)

test: ## Run all unit tests
	go test -v ./...

test-race: ## Run tests with race detector
	go test -race -count=1 ./...

cover: ## Generate test coverage report
	go test -race -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out

vet: ## Run go vet
	go vet ./...

fmt: ## Format Go source files
	gofmt -s -w .

docker-up: ## Start local stack (service + Mailpit)
	docker compose up --build -d

docker-down: ## Stop local stack
	docker compose down

clean: ## Remove build and coverage artifacts
	rm -rf bin coverage.out coverage.html
