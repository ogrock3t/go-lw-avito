package config

import (
	"fmt"
	"os"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/ilyakaznacheev/cleanenv"

	"github.com/ogrock3t/go-lw-avito/internal/retry"
)

type OTLPProtocol string

const (
	OTLPProtocolHTTPProtobuf OTLPProtocol = "http/protobuf"
)

type Config struct {
	LogLevel        string        `env:"LOG_LEVEL" env-required:"true" validate:"oneof=debug info warn error"`
	ShutdownTimeout time.Duration `env:"SHUTDOWN_TIMEOUT" env-required:"true" validate:"gt=0"`

	HTTP      HTTPConfig
	GRPC      GRPCConfig
	Database  DatabaseConfig
	Telemetry TelemetryConfig
	Positions PositionsConfig
	Push      PushConfig
	Retry     retry.Policy
	Broker    BrokerConfig
	Outbox    OutboxConfig
}

type HTTPConfig struct {
	Addr              string        `env:"HTTP_ADDR" env-required:"true" validate:"required"`
	ReadTimeout       time.Duration `env:"HTTP_READ_TIMEOUT" env-required:"true" validate:"gt=0"`
	ReadHeaderTimeout time.Duration `env:"HTTP_READ_HEADER_TIMEOUT" env-required:"true" validate:"gt=0"`
	WriteTimeout      time.Duration `env:"HTTP_WRITE_TIMEOUT" env-required:"true" validate:"gt=0"`
	IdleTimeout       time.Duration `env:"HTTP_IDLE_TIMEOUT" env-required:"true" validate:"gt=0"`
}

type GRPCConfig struct {
	Addr string `env:"GRPC_ADDR" env-default:":9091" validate:"required"`
}

type DatabaseConfig struct {
	URL             string        `env:"DATABASE_URL" env-required:"true" validate:"required"`
	MaxConns        int32         `env:"DATABASE_MAX_CONNS" env-required:"true" validate:"gt=0"`
	MinConns        int32         `env:"DATABASE_MIN_CONNS" env-required:"true" validate:"gte=0,ltefield=MaxConns"`
	MaxConnLifetime time.Duration `env:"DATABASE_MAX_CONN_LIFETIME" env-required:"true" validate:"gt=0"`
	ConnectTimeout  time.Duration `env:"DATABASE_CONNECT_TIMEOUT" env-required:"true" validate:"gt=0"`
	QueryTimeout    time.Duration `env:"DATABASE_QUERY_TIMEOUT" env-required:"true" validate:"gt=0"`
}

type TelemetryConfig struct {
	ServiceName        string       `env:"OTEL_SERVICE_NAME" env-required:"true" validate:"required"`
	ExporterEndpoint   string       `env:"OTEL_EXPORTER_OTLP_ENDPOINT" env-required:"true" validate:"required"`
	ExporterProtocol   OTLPProtocol `env:"OTEL_EXPORTER_OTLP_PROTOCOL" env-required:"true" validate:"eq=http/protobuf"`
	ResourceAttributes string       `env:"OTEL_RESOURCE_ATTRIBUTES"`
	TracesSampler      string       `env:"OTEL_TRACES_SAMPLER" env-required:"true" validate:"oneof=always_on always_off parentbased_always_on parentbased_always_off"`
}

type PositionsConfig struct {
	CheckInterval time.Duration `env:"POSITION_CHECK_INTERVAL" env-default:"30s" validate:"gt=0"`
	StaleAfter    time.Duration `env:"POSITION_STALE_AFTER" env-default:"60s" validate:"gt=0"`
	Workers       int           `env:"POSITION_WORKERS" env-default:"4" validate:"gt=0"`
	QueueSize     int           `env:"POSITION_QUEUE_SIZE" env-default:"100" validate:"gt=0"`
}

type PushConfig struct {
	RateLimitRPS   int           `env:"PUSH_RATE_LIMIT_RPS" env-default:"20" validate:"gt=0"`
	RateLimitBurst int           `env:"PUSH_RATE_LIMIT_BURST" env-default:"40" validate:"gt=0"`
	GRPCAddr       string        `env:"PUSH_GRPC_ADDR" env-required:"true" validate:"required"`
	RequestTimeout time.Duration `env:"PUSH_REQUEST_TIMEOUT" env-default:"1s" validate:"gt=0"`
}

type OutboxConfig struct {
	PollInterval time.Duration `env:"OUTBOX_POLL_INTERVAL" env-default:"1s" validate:"gt=0"`
	BatchSize    int           `env:"OUTBOX_BATCH_SIZE" env-default:"100" validate:"gt=0"`
}

type BrokerConfig struct {
	Brokers          []string      `env:"BROKER_BROKERS" env-required:"true" validate:"min=1,dive,required"`
	EventsTopic      string        `env:"TRIP_EVENTS_TOPIC" env-default:"trip.events.v1" validate:"required"`
	PublishTimeout   time.Duration `env:"BROKER_PUBLISH_TIMEOUT" env-default:"1s" validate:"gt=0"`
	CommandsTopic    string        `env:"TRIP_COMMANDS_TOPIC" env-default:"trip.commands.v1" validate:"required,nefield=CommandsDLQTopic"`
	CommandsDLQTopic string        `env:"TRIP_COMMANDS_DLQ_TOPIC" env-default:"trip.commands.v1.dlq" validate:"required"`
	ConsumerGroup    string        `env:"CONSUMER_GROUP" env-default:"trip-service" validate:"required"`
	ConsumerWorkers  int           `env:"CONSUMER_WORKERS" env-default:"4" validate:"gte=1,lte=8"`
	ConsumerTimeout  time.Duration `env:"CONSUMER_REQUEST_TIMEOUT" env-default:"2s" validate:"gt=0"`
}

func Load() (Config, error) {
	var cfg Config

	if err := readConfig(&cfg); err != nil {
		return Config{}, err
	}

	if err := validateConfig(cfg); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func readConfig(cfg *Config) error {
	if _, err := os.Stat(".env"); err == nil {
		if err := cleanenv.ReadConfig(".env", cfg); err != nil {
			return fmt.Errorf("read .env config: %w", err)
		}

		return nil
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("check .env file: %w", err)
	}

	if err := cleanenv.ReadEnv(cfg); err != nil {
		return fmt.Errorf("read env config: %w", err)
	}

	return nil
}

func validateConfig(cfg Config) error {
	validate := validator.New(validator.WithRequiredStructEnabled())

	if err := validate.Struct(cfg); err != nil {
		return fmt.Errorf("validate config: %w", err)
	}

	return nil
}
