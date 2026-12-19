APP_NAME := trip-service
BIN_DIR := bin
SHELL := /bin/bash
.DEFAULT_GOAL := help

.PHONY: help
help: ## показывает список целей
	@echo "available targets:"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-15s %s\n", $$1, $$2}'


.PHONY: build
build: ## собирает бинарь в bin/
	go build -o $(BIN_DIR)/$(APP_NAME) ./cmd/trip-service


.PHONY: run
run: ## запускает сервис
	set -a && source .env && set +a && go run ./cmd/trip-service


.PHONY: generate
generate: ## генерирует код из OpenAPI, protobuf и моки
	go tool oapi-codegen \
		-generate types,chi-server \
		-package api \
		-include-operation-ids createTrip,getTrip,finishTrip,health,ready,createTripPosition,listTripPositions \
		-o api/api.gen.go \
		contracts/openapi/trip-service.openapi.yaml

	protoc -I contracts/proto \
		--go_out=. \
		--go_opt=module=github.com/Ksusha-Pushkova/trip_go \
		--go_opt="Mpush/v1/push.proto=github.com/Ksusha-Pushkova/trip_go/gen/push/v1;pushv1" \
		--go-grpc_out=. \
		--go-grpc_opt=module=github.com/Ksusha-Pushkova/trip_go \
		--go-grpc_opt="Mpush/v1/push.proto=github.com/Ksusha-Pushkova/trip_go/gen/push/v1;pushv1" \
		trip/v1/trip_service.proto \
		push/v1/push.proto

	go generate ./...


.PHONY: migrate
migrate: ## накатить все миграции
	set -a && source .env && set +a && go tool goose -dir migrations postgres "$$DATABASE_URL" up


.PHONY: migrate-down
migrate-down: ## откатить последнюю миграцию
	set -a && source .env && set +a && go tool goose -dir migrations postgres "$$DATABASE_URL" down


.PHONY: migrate-status
migrate-status: ## показать статус миграций
	set -a && source .env && set +a && go tool goose -dir migrations postgres "$$DATABASE_URL" status


.PHONY: test
test: ## прогнать все тесты
	go test -race ./...

.PHONY: clean
clean: ## удаляет собранные бинари
	-rm -rf $(BIN_DIR)

.PHONY: lint
lint: ## запускает golangci-lint
	golangci-lint run

.PHONY: test-integration
test-integration:
	set -a && source .env && set +a && go test -count=1 -tags=integration -v ./internal/repository/postgres ./internal/infra/kafka
