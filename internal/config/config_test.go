package config

import (
	"os"
	"strings"
	"testing"
)

func TestLoad_DefaultValues(t *testing.T) {
	// Clean environment
	os.Clearenv()
	t.Setenv("DATABASE_URL", "postgres://localhost:5432/db")

	c, err := Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if c.DatabaseURL != "postgres://localhost:5432/db" {
		t.Errorf("expected DATABASE_URL to be 'postgres://localhost:5432/db', got '%s'", c.DatabaseURL)
	}
	if c.DBMaxOpenConns != 50 {
		t.Errorf("expected DBMaxOpenConns 50, got %d", c.DBMaxOpenConns)
	}
	if c.APIHost != "0.0.0.0" {
		t.Errorf("expected APIHost '0.0.0.0', got '%s'", c.APIHost)
	}
	if c.APIPort != 8080 {
		t.Errorf("expected APIPort 8080, got %d", c.APIPort)
	}
	if c.ListenFallbackSweepSeconds != 30 {
		t.Errorf("expected ListenFallbackSweepSeconds 30, got %d", c.ListenFallbackSweepSeconds)
	}
	if c.LeaseTTLSeconds != 30 {
		t.Errorf("expected LeaseTTLSeconds 30, got %d", c.LeaseTTLSeconds)
	}
	if c.HeartbeatIntervalSeconds != 10 {
		t.Errorf("expected HeartbeatIntervalSeconds 10, got %d", c.HeartbeatIntervalSeconds)
	}
	if c.MaxTaskAttempts != 3 {
		t.Errorf("expected MaxTaskAttempts 3, got %d", c.MaxTaskAttempts)
	}
	if c.ShutdownTimeoutSeconds != 15 {
		t.Errorf("expected ShutdownTimeoutSeconds 15, got %d", c.ShutdownTimeoutSeconds)
	}
	if c.ReaperIntervalSeconds != 1 {
		t.Errorf("expected ReaperIntervalSeconds 1, got %d", c.ReaperIntervalSeconds)
	}
	if c.OTELExporterOTLPEndpoint != "http://localhost:4317" {
		t.Errorf("expected OTELExporterOTLPEndpoint 'http://localhost:4317', got '%s'", c.OTELExporterOTLPEndpoint)
	}
	if c.OTELServiceName != "cronos" {
		t.Errorf("expected OTELServiceName 'cronos', got '%s'", c.OTELServiceName)
	}
	if c.LogLevel != "info" {
		t.Errorf("expected LogLevel 'info', got '%s'", c.LogLevel)
	}
	if c.LogFormat != "json" {
		t.Errorf("expected LogFormat 'json', got '%s'", c.LogFormat)
	}
}

func TestLoad_FullOverride(t *testing.T) {
	os.Clearenv()
	t.Setenv("DATABASE_URL", "postgres://other:5432/db")
	t.Setenv("DB_MAX_OPEN_CONNS", "100")
	t.Setenv("API_HOST", "127.0.0.1")
	t.Setenv("API_PORT", "9090")
	t.Setenv("LISTEN_FALLBACK_SWEEP_SECONDS", "60")
	t.Setenv("LEASE_TTL_SECONDS", "120")
	t.Setenv("HEARTBEAT_INTERVAL_SECONDS", "30")
	t.Setenv("MAX_TASK_ATTEMPTS", "5")
	t.Setenv("SHUTDOWN_TIMEOUT_SECONDS", "45")
	t.Setenv("REAPER_INTERVAL_SECONDS", "5")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel:4317")
	t.Setenv("OTEL_SERVICE_NAME", "my-cronos")
	t.Setenv("LOG_LEVEL", "debug")
	t.Setenv("LOG_FORMAT", "text")

	c, err := Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if c.DatabaseURL != "postgres://other:5432/db" {
		t.Errorf("expected DatabaseURL 'postgres://other:5432/db', got '%s'", c.DatabaseURL)
	}
	if c.DBMaxOpenConns != 100 {
		t.Errorf("expected DBMaxOpenConns 100, got %d", c.DBMaxOpenConns)
	}
	if c.APIHost != "127.0.0.1" {
		t.Errorf("expected APIHost '127.0.0.1', got '%s'", c.APIHost)
	}
	if c.APIPort != 9090 {
		t.Errorf("expected APIPort 9090, got %d", c.APIPort)
	}
	if c.ListenFallbackSweepSeconds != 60 {
		t.Errorf("expected ListenFallbackSweepSeconds 60, got %d", c.ListenFallbackSweepSeconds)
	}
	if c.LeaseTTLSeconds != 120 {
		t.Errorf("expected LeaseTTLSeconds 120, got %d", c.LeaseTTLSeconds)
	}
	if c.HeartbeatIntervalSeconds != 30 {
		t.Errorf("expected HeartbeatIntervalSeconds 30, got %d", c.HeartbeatIntervalSeconds)
	}
	if c.MaxTaskAttempts != 5 {
		t.Errorf("expected MaxTaskAttempts 5, got %d", c.MaxTaskAttempts)
	}
	if c.ShutdownTimeoutSeconds != 45 {
		t.Errorf("expected ShutdownTimeoutSeconds 45, got %d", c.ShutdownTimeoutSeconds)
	}
	if c.ReaperIntervalSeconds != 5 {
		t.Errorf("expected ReaperIntervalSeconds 5, got %d", c.ReaperIntervalSeconds)
	}
	if c.OTELExporterOTLPEndpoint != "http://otel:4317" {
		t.Errorf("expected OTELExporterOTLPEndpoint 'http://otel:4317', got '%s'", c.OTELExporterOTLPEndpoint)
	}
	if c.OTELServiceName != "my-cronos" {
		t.Errorf("expected OTELServiceName 'my-cronos', got '%s'", c.OTELServiceName)
	}
	if c.LogLevel != "debug" {
		t.Errorf("expected LogLevel 'debug', got '%s'", c.LogLevel)
	}
	if c.LogFormat != "text" {
		t.Errorf("expected LogFormat 'text', got '%s'", c.LogFormat)
	}
}

func TestLoad_ValidationErrors(t *testing.T) {
	tests := []struct {
		name        string
		env         map[string]string
		errContains string
	}{
		{
			name:        "Missing DATABASE_URL",
			env:         map[string]string{},
			errContains: "DATABASE_URL is required",
		},
		{
			name:        "Empty DATABASE_URL",
			env:         map[string]string{"DATABASE_URL": "   "},
			errContains: "DATABASE_URL is required",
		},
		{
			name:        "Parse Error Integer",
			env:         map[string]string{"DATABASE_URL": "db", "API_PORT": "abc"},
			errContains: "API_PORT",
		},
		{
			name:        "Negative Integer Limit",
			env:         map[string]string{"DATABASE_URL": "db", "DB_MAX_OPEN_CONNS": "-5"},
			errContains: "DB_MAX_OPEN_CONNS must be greater than 0",
		},
		{
			name:        "Zero Integer Limit",
			env:         map[string]string{"DATABASE_URL": "db", "MAX_TASK_ATTEMPTS": "0"},
			errContains: "MAX_TASK_ATTEMPTS must be greater than 0",
		},
		{
			name:        "Port Bounds",
			env:         map[string]string{"DATABASE_URL": "db", "API_PORT": "99999"},
			errContains: "API_PORT must be between 1 and 65535",
		},
		{
			name:        "Invalid Log Level",
			env:         map[string]string{"DATABASE_URL": "db", "LOG_LEVEL": "unknown"},
			errContains: "LOG_LEVEL must be one of: debug, info, warn, error",
		},
		{
			name:        "Invalid Log Format",
			env:         map[string]string{"DATABASE_URL": "db", "LOG_FORMAT": "yaml"},
			errContains: "LOG_FORMAT must be one of: text, json",
		},
		{
			name:        "Cross Field Invariant",
			env:         map[string]string{"DATABASE_URL": "db", "HEARTBEAT_INTERVAL_SECONDS": "20", "LEASE_TTL_SECONDS": "30"},
			errContains: "HEARTBEAT_INTERVAL_SECONDS must be less than LEASE_TTL_SECONDS / 2",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			os.Clearenv()
			for k, v := range tt.env {
				t.Setenv(k, v)
			}
			c, err := Load()
			if err == nil {
				t.Fatalf("expected error containing '%s', got nil", tt.errContains)
			}
			if c != nil {
				t.Errorf("expected config to be nil on error, got %+v", c)
			}
			if !contains(err.Error(), tt.errContains) {
				t.Errorf("expected error to contain '%s', got '%v'", tt.errContains, err)
			}
		})
	}
}

func contains(s, substr string) bool {
	return strings.Contains(s, substr)
}

func TestLoad_HeartbeatLeaseBoundary(t *testing.T) {
	tests := []struct {
		name      string
		lease     string
		heartbeat string
		wantErr   bool
	}{
		{name: "docs/09 test profile: 1 < 3/2", lease: "3", heartbeat: "1", wantErr: false},
		{name: "odd lease: 15 < 31/2", lease: "31", heartbeat: "15", wantErr: false},
		{name: "defaults: 10 < 30/2", lease: "30", heartbeat: "10", wantErr: false},
		{name: "exactly half is rejected: 15 = 30/2", lease: "30", heartbeat: "15", wantErr: true},
		{name: "above half: 2 > 3/2", lease: "3", heartbeat: "2", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			os.Clearenv()
			t.Setenv("DATABASE_URL", "db")
			t.Setenv("LEASE_TTL_SECONDS", tt.lease)
			t.Setenv("HEARTBEAT_INTERVAL_SECONDS", tt.heartbeat)

			_, err := Load()
			if tt.wantErr {
				if err == nil || !strings.Contains(err.Error(), "HEARTBEAT_INTERVAL_SECONDS must be less than LEASE_TTL_SECONDS / 2") {
					t.Fatalf("Load() = %v, want the heartbeat/lease relation error", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Load() = %v, want nil", err)
			}
		})
	}
}

func TestLoad_OTLPEndpoint(t *testing.T) {
	valid := []struct {
		name  string
		set   bool
		value string
		want  string
	}{
		{"unset", false, "", "http://localhost:4317"},
		{"empty means export off", true, "", ""},
		{"http with port", true, "http://localhost:4317", "http://localhost:4317"},
		{"https without port", true, "https://collector", "https://collector"},
		{"trailing slash", true, "http://collector/", "http://collector/"},
		{"ipv6 with port", true, "http://[::1]:4317", "http://[::1]:4317"},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			os.Clearenv()
			t.Setenv("DATABASE_URL", "postgres://localhost:5432/db")
			if tc.set {
				t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", tc.value)
			}
			c, err := Load()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if c.OTELExporterOTLPEndpoint != tc.want {
				t.Fatalf("endpoint = %q, want %q", c.OTELExporterOTLPEndpoint, tc.want)
			}
		})
	}

	invalid := []string{
		"ftp://x",
		"http://",
		"http://:4317",
		"http://localhost:0",
		"http://localhost:65536",
		"http://localhost:",
		"http://[::1]:",
		"http://user@host",
		"http://host?q",
		"http://host?",
		"http://host#f",
		"http://localhost:4317#",
		"http://host/v1/traces",
		"http:host",
		"localhost:4317",
		"http://localhost:port",
	}
	for _, value := range invalid {
		t.Run("invalid "+value, func(t *testing.T) {
			os.Clearenv()
			t.Setenv("DATABASE_URL", "postgres://localhost:5432/db")
			t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", value)
			_, err := Load()
			if err != errInvalidOTLPEndpoint { //nolint:errorlint,err113 // the fixed sentinel itself, unwrapped
				t.Fatalf("Load error = %v, want errInvalidOTLPEndpoint", err)
			}
			const want = "config: OTEL_EXPORTER_OTLP_ENDPOINT must be an http or https URL with a host, an optional port and no path, query, fragment or user information"
			if err.Error() != want {
				t.Fatalf("error text = %q", err.Error())
			}
		})
	}
}
