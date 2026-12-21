.PHONY: generate migrate migrate-up migrate-down migrate-status run test test-integration lint

generate:
	go tool oapi-codegen \
		-generate types,chi-server \
		-package api \
		-o internal/generated/api.gen.go \
		contracts/openapi/trip-service.openapi.yaml

	@set -eu; \
	plugins=$$(mktemp -d); \
	trap 'rm -rf "$$plugins"' EXIT; \
	go build -o "$$plugins/protoc-gen-go" google.golang.org/protobuf/cmd/protoc-gen-go; \
	go build -o "$$plugins/protoc-gen-go-grpc" google.golang.org/grpc/cmd/protoc-gen-go-grpc; \
	PATH="$$plugins:$$PATH" protoc \
		-I contracts/proto \
		--go_out=internal/generated --go_opt=paths=source_relative \
		--go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative \
		'--go_opt=Mpush/v1/push.proto=github.com/ogrock3t/go-lw-avito/internal/generated/push/v1;pushv1' \
		'--go-grpc_opt=Mpush/v1/push.proto=github.com/ogrock3t/go-lw-avito/internal/generated/push/v1;pushv1' \
		contracts/proto/trip/v1/trip_service.proto contracts/proto/push/v1/push.proto

	go generate ./...

migrate: migrate-up

migrate-up:
	set -a; . ./.env; set +a; go tool goose -dir migrations postgres "$$DATABASE_URL" up

migrate-down:
	set -a; . ./.env; set +a; go tool goose -dir migrations postgres "$$DATABASE_URL" down

migrate-status:
	set -a; . ./.env; set +a; go tool goose -dir migrations postgres "$$DATABASE_URL" status

run:
	set -a; . ./.env.example; . ./.env; set +a; exec go run ./cmd/trip-service

test:
	go test -race -covermode=atomic -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out | tail -n 1

test-integration:
	set -a; . ./.env; set +a; go test -race -count=2 -tags=integration \
		./internal/repository/trip/... ./internal/infra/postgres/... ./internal/consumer/tripcommands/... ./internal/worker/outbox/...

lint:
	go tool golangci-lint run ./...
