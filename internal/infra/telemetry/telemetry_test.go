package telemetry

import (
	"testing"

	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"

	"github.com/ogrock3t/go-lw-avito/internal/config"
)

func TestNewResourceServiceVersion(t *testing.T) {
	cfg := config.TelemetryConfig{ServiceName: "trip-service"}
	res, err := newResource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if version, _ := res.Set().Value(semconv.ServiceVersionKey); version.AsString() == "" {
		t.Fatal("expected service.version on the default resource")
	}

	cfg.ResourceAttributes = "service.version=1.2.3"
	res, err = newResource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if version, _ := res.Set().Value(semconv.ServiceVersionKey); version.AsString() != "1.2.3" {
		t.Errorf("configured service.version = %q, want 1.2.3", version.AsString())
	}
}
