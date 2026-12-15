package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
)

const (
	defaultDBMaxOpenConns             = 50
	defaultAPIHost                    = "0.0.0.0"
	defaultAPIPort                    = 8080
	defaultListenFallbackSweepSeconds = 30
	defaultLeaseTTLSeconds            = 30
	defaultHeartbeatIntervalSeconds   = 10
	defaultMaxTaskAttempts            = 3
	defaultShutdownTimeoutSeconds     = 15
	defaultReaperIntervalSeconds      = 1
	defaultOTELExporterOTLPEndpoint   = "http://localhost:4317"
	defaultOTELServiceName            = "cronos"
	defaultLogLevel                   = "info"
	defaultLogFormat                  = "json"
)

var (
	errMissingDatabaseURL            = errors.New("config: DATABASE_URL is required")
	errInvalidDBMaxOpenConns         = errors.New("config: DB_MAX_OPEN_CONNS must be greater than 0")
	errInvalidListenFallbackSweep    = errors.New("config: LISTEN_FALLBACK_SWEEP_SECONDS must be greater than 0")
	errInvalidLeaseTTL               = errors.New("config: LEASE_TTL_SECONDS must be greater than 0")
	errInvalidHeartbeatInterval      = errors.New("config: HEARTBEAT_INTERVAL_SECONDS must be greater than 0")
	errInvalidMaxTaskAttempts        = errors.New("config: MAX_TASK_ATTEMPTS must be greater than 0")
	errInvalidShutdownTimeout        = errors.New("config: SHUTDOWN_TIMEOUT_SECONDS must be greater than 0")
	errInvalidReaperInterval         = errors.New("config: REAPER_INTERVAL_SECONDS must be greater than 0")
	errInvalidAPIPort                = errors.New("config: API_PORT must be between 1 and 65535")
	errInvalidLogLevel               = errors.New("config: LOG_LEVEL must be one of: debug, info, warn, error")
	errInvalidLogFormat              = errors.New("config: LOG_FORMAT must be one of: text, json")
	errInvalidHeartbeatLeaseRelation = errors.New("config: HEARTBEAT_INTERVAL_SECONDS must be less than LEASE_TTL_SECONDS / 2")
	// errInvalidOTLPEndpoint never includes the value, which may contain credentials.
	errInvalidOTLPEndpoint = errors.New("config: OTEL_EXPORTER_OTLP_ENDPOINT must be an http or https URL with a host, an optional port and no path, query, fragment or user information")
)

// Config represents global configuration state, sourced exclusively from environment at startup.
type Config struct {
	// Mandatory PostgreSQL connection string shared by all components.
	DatabaseURL string

	// Maximum allowed concurrent DB connections (pool size), prevents connection exhaustion.
	DBMaxOpenConns int

	// IP address the API Gateway binds to.
	APIHost string

	// Network port the API Gateway listens on.
	APIPort int

	// Interval for the Worker to poll Eligible Tasks missed by LISTEN/NOTIFY.
	ListenFallbackSweepSeconds int

	// Max duration a Task can remain Claimed without a heartbeat (lease validity).
	LeaseTTLSeconds int

	// Frequency for Workers to renew (Claimed) Task leases.
	// Must be < LeaseTTLSeconds / 2 to tolerate network latency and failures.
	HeartbeatIntervalSeconds int

	// Retry limit for failing Tasks.
	// If a Task's attempt_count exceeds this, the Worker quarantines the Task as Failed.
	MaxTaskAttempts int

	// Grace period for in-flight Tasks to drain upon termination (SIGTERM/SIGINT) before forcing exit.
	ShutdownTimeoutSeconds int

	// Frequency at which the Active Reaper scans for lapsed Tasks (expired leases).
	ReaperIntervalSeconds int

	// OTLP gRPC endpoint for exporting traces to Jaeger. Unset uses the default; set but empty turns
	// export off, while spans are still created and incoming trace context is still continued.
	OTELExporterOTLPEndpoint string

	// OTel service.name attached to every trace.
	// Used to distinguish this service's traces in a shared tracing backend.
	OTELServiceName string

	// Controls verbosity of stdout application logs (debug/info/warn/error).
	LogLevel string

	// Determines serialization of log entries (text/json).
	LogFormat string
}

func Load() (*Config, error) {
	c := &Config{}

	dbURL := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if dbURL == "" {
		return nil, errMissingDatabaseURL
	}
	c.DatabaseURL = dbURL

	c.APIHost = getEnvOrDefault("API_HOST", defaultAPIHost)
	// LookupEnv, not getEnvOrDefault: an endpoint set to "" must stay empty; it turns export off.
	c.OTELExporterOTLPEndpoint = defaultOTELExporterOTLPEndpoint
	if val, ok := os.LookupEnv("OTEL_EXPORTER_OTLP_ENDPOINT"); ok {
		c.OTELExporterOTLPEndpoint = val
	}
	c.OTELServiceName = getEnvOrDefault("OTEL_SERVICE_NAME", defaultOTELServiceName)
	c.LogLevel = getEnvOrDefault("LOG_LEVEL", defaultLogLevel)
	c.LogFormat = getEnvOrDefault("LOG_FORMAT", defaultLogFormat)

	var err error
	if c.DBMaxOpenConns, err = getEnvIntOrDefault("DB_MAX_OPEN_CONNS", defaultDBMaxOpenConns); err != nil {
		return nil, err
	}
	if c.APIPort, err = getEnvIntOrDefault("API_PORT", defaultAPIPort); err != nil {
		return nil, err
	}
	if c.ListenFallbackSweepSeconds, err = getEnvIntOrDefault("LISTEN_FALLBACK_SWEEP_SECONDS", defaultListenFallbackSweepSeconds); err != nil {
		return nil, err
	}
	if c.LeaseTTLSeconds, err = getEnvIntOrDefault("LEASE_TTL_SECONDS", defaultLeaseTTLSeconds); err != nil {
		return nil, err
	}
	if c.HeartbeatIntervalSeconds, err = getEnvIntOrDefault("HEARTBEAT_INTERVAL_SECONDS", defaultHeartbeatIntervalSeconds); err != nil {
		return nil, err
	}
	if c.MaxTaskAttempts, err = getEnvIntOrDefault("MAX_TASK_ATTEMPTS", defaultMaxTaskAttempts); err != nil {
		return nil, err
	}
	if c.ShutdownTimeoutSeconds, err = getEnvIntOrDefault("SHUTDOWN_TIMEOUT_SECONDS", defaultShutdownTimeoutSeconds); err != nil {
		return nil, err
	}
	if c.ReaperIntervalSeconds, err = getEnvIntOrDefault("REAPER_INTERVAL_SECONDS", defaultReaperIntervalSeconds); err != nil {
		return nil, err
	}

	if err := validateConstraints(c); err != nil {
		return nil, err
	}

	return c, nil
}

func getEnvOrDefault(key, defaultValue string) string {
	if val, ok := os.LookupEnv(key); ok && val != "" {
		return val
	}
	return defaultValue
}

func getEnvIntOrDefault(key string, defaultValue int) (int, error) {
	val, ok := os.LookupEnv(key)
	if !ok || val == "" {
		return defaultValue, nil
	}
	parsed, err := strconv.Atoi(val)
	if err != nil {
		return 0, fmt.Errorf("config: %s: %w", key, err)
	}
	return parsed, nil
}

func validateConstraints(c *Config) error {
	if c.DBMaxOpenConns <= 0 {
		return errInvalidDBMaxOpenConns
	}
	if c.ListenFallbackSweepSeconds <= 0 {
		return errInvalidListenFallbackSweep
	}
	if c.LeaseTTLSeconds <= 0 {
		return errInvalidLeaseTTL
	}
	if c.HeartbeatIntervalSeconds <= 0 {
		return errInvalidHeartbeatInterval
	}
	if c.MaxTaskAttempts <= 0 {
		return errInvalidMaxTaskAttempts
	}
	if c.ShutdownTimeoutSeconds <= 0 {
		return errInvalidShutdownTimeout
	}
	if c.ReaperIntervalSeconds <= 0 {
		return errInvalidReaperInterval
	}

	if c.APIPort < 1 || c.APIPort > 65535 {
		return errInvalidAPIPort
	}

	switch c.LogLevel {
	case "debug", "info", "warn", "error":
		// valid
	default:
		return errInvalidLogLevel
	}

	switch c.LogFormat {
	case "text", "json":
		// valid
	default:
		return errInvalidLogFormat
	}

	if err := validateOTLPEndpoint(c.OTELExporterOTLPEndpoint); err != nil {
		return err
	}

	// Compare without integer division: 3/2 would truncate to 1 and reject a 1s heartbeat
	// with a 3s lease, which is strictly less than half the lease (docs/09 test profile).
	if 2*c.HeartbeatIntervalSeconds >= c.LeaseTTLSeconds {
		return errInvalidHeartbeatLeaseRelation
	}

	return nil
}

// validateOTLPEndpoint accepts "" (export off) or an http/https URL with a host, an optional port
// in 1..65535, and no user information, query, fragment or path other than "/". Every failure
// returns errInvalidOTLPEndpoint, so a value that may hold credentials is never echoed.
func validateOTLPEndpoint(endpoint string) error {
	if endpoint == "" {
		return nil
	}
	// url.Parse leaves no trace of an empty trailing "#" (there is no ForceFragment), so check first.
	if strings.Contains(endpoint, "#") {
		return errInvalidOTLPEndpoint
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return errInvalidOTLPEndpoint
	}
	switch {
	case u.Scheme != "http" && u.Scheme != "https":
		return errInvalidOTLPEndpoint
	case u.Opaque != "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "":
		return errInvalidOTLPEndpoint
	case u.Hostname() == "":
		return errInvalidOTLPEndpoint
	// "http://localhost:" parses with an empty Port(), so catch the trailing colon on Host.
	case strings.HasSuffix(u.Host, ":"):
		return errInvalidOTLPEndpoint
	case u.Path != "" && u.Path != "/":
		return errInvalidOTLPEndpoint
	}
	if port := u.Port(); port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return errInvalidOTLPEndpoint
		}
	}
	return nil
}
