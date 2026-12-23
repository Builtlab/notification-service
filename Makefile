APP_NAME := notification-service
BINARY := bin/$(APP_NAME)
CMD_PATH := ./cmd/server
IMAGE ?= quocdanhmyker/notification-service
TAG ?= $(shell git describe --tags --exact-match 2>/dev/null || git rev-parse --short HEAD)
PLATFORMS ?= linux/amd64,linux/arm64
BUILDER ?= notification-multiarch

.PHONY: help build run test test-race cover vet fmt docker-up docker-down docker-build docker-push release clean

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

docker-up: ## Start local stack (service + Postgres + Mailpit)
	docker compose up --build -d

docker-down: ## Stop local stack
	docker compose down

docker-build: ## Build local Docker image ($(IMAGE):$(TAG))
	docker build -t $(IMAGE):$(TAG) .

docker-push: ## Build and push multi-arch Docker image ($(IMAGE):$(TAG)) to Docker Hub
	@docker buildx inspect $(BUILDER) >/dev/null 2>&1 || docker buildx create --name $(BUILDER) --driver docker-container
	docker buildx build --builder $(BUILDER) --platform $(PLATFORMS) -t $(IMAGE):$(TAG) --push .

release: ## Create annotated git tag and push to origin (usage: make release VERSION=v1.0.0)
	@if [ -z "$(VERSION)" ]; then echo "Usage: make release VERSION=v1.0.0" >&2; exit 1; fi
	git tag -a $(VERSION) -m "release $(VERSION)"
	git push origin $(VERSION)

clean: ## Remove build and coverage artifacts
	rm -rf bin coverage.out coverage.html
