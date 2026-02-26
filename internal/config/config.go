package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/kelseyhightower/envconfig"
)

// Config stores application settings loaded from environment variables.
type Config struct {
	GRPCPort int `envconfig:"ASYNC_RATES_GRPC_PORT" default:"12500"`

	PostgresHost     string        `envconfig:"ASYNC_RATES_POSTGRES_HOST" default:"localhost"`
	PostgresPort     int           `envconfig:"ASYNC_RATES_POSTGRES_PORT" default:"5432"`
	PostgresUser     string        `envconfig:"ASYNC_RATES_POSTGRES_USER" required:"true"`
	PostgresPassword string        `envconfig:"ASYNC_RATES_POSTGRES_PASSWORD" required:"true"`
	PostgresDBName   string        `envconfig:"ASYNC_RATES_POSTGRES_DB" required:"true"`
	PostgresSSLMode  string        `envconfig:"ASYNC_RATES_POSTGRES_SSL_MODE"`
	DBConnectTimeout time.Duration `envconfig:"ASYNC_RATES_DB_CONNECT_TIMEOUT" default:"15s"`

	DatabaseConnectionString string `envconfig:"-"` // built from Postgres fields

	FetchRateMaxWorkers  int           `envconfig:"ASYNC_RATES_FETCH_RATE_MAX_WORKERS" default:"5"`
	FetchRateMaxAttempts int           `envconfig:"ASYNC_RATES_FETCH_RATE_MAX_ATTEMPTS" default:"10"`
	RescueStuckJobsAfter time.Duration `envconfig:"ASYNC_RATES_RESCUE_STUCK_JOBS_AFTER" default:"1m"`
	FetchPollInterval    time.Duration `envconfig:"ASYNC_RATES_FETCH_POLL_INTERVAL" default:"2s"`

	LogLevel               slog.Level    `envconfig:"ASYNC_RATES_LOG_LEVEL" default:"warn"`
	FXBaseURL              string        `envconfig:"ASYNC_RATES_FX_BASE_URL" default:"https://api.frankfurter.dev"`
	ProviderRequestTimeout time.Duration `envconfig:"ASYNC_RATES_PROVIDER_REQUEST_TIMEOUT" default:"2s"`
	CoalesceWindow         time.Duration `envconfig:"ASYNC_RATES_COALESCE_WINDOW" default:"1s"`
	ShutdownTimeout        time.Duration `envconfig:"ASYNC_RATES_SHUTDOWN_TIMEOUT" default:"10s"`
	Env                    string        `envconfig:"ASYNC_RATES_ENV" default:"dev"`
}

// Load builds Config from environment variables.
func Load() (*Config, error) {
	var cfg Config
	if err := envconfig.Process("", &cfg); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}

	if cfg.PostgresSSLMode == "" {
		if cfg.IsDev() {
			cfg.PostgresSSLMode = "disable"
		} else {
			cfg.PostgresSSLMode = "require"
		}
	}

	cfg.DatabaseConnectionString = buildConnectionString(cfg)

	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}

	return &cfg, nil
}

// IsDev reports whether the application is running in development mode.
func (c Config) IsDev() bool {
	return c.Env == "dev"
}

func (c Config) validate() error {
	var errs []string

	if c.GRPCPort <= 0 {
		errs = append(errs, "ASYNC_RATES_GRPC_PORT must be positive")
	}
	if c.PostgresPort <= 0 {
		errs = append(errs, "ASYNC_RATES_POSTGRES_PORT must be positive")
	}
	if c.DBConnectTimeout <= 0 {
		errs = append(errs, "ASYNC_RATES_DB_CONNECT_TIMEOUT must be positive")
	}
	if c.FetchRateMaxWorkers <= 0 {
		errs = append(errs, "ASYNC_RATES_FETCH_RATE_MAX_WORKERS must be positive")
	}
	if c.FetchRateMaxAttempts <= 0 {
		errs = append(errs, "ASYNC_RATES_FETCH_RATE_MAX_ATTEMPTS must be positive")
	}
	if c.RescueStuckJobsAfter <= 0 {
		errs = append(errs, "ASYNC_RATES_RESCUE_STUCK_JOBS_AFTER must be positive")
	}
	if c.FetchPollInterval <= 0 {
		errs = append(errs, "ASYNC_RATES_FETCH_POLL_INTERVAL must be positive")
	}
	if _, err := url.Parse(c.FXBaseURL); err != nil || c.FXBaseURL == "" {
		errs = append(errs, "ASYNC_RATES_FX_BASE_URL must be a valid URL")
	}
	if c.ProviderRequestTimeout <= 0 {
		errs = append(errs, "ASYNC_RATES_PROVIDER_REQUEST_TIMEOUT must be positive")
	}
	if c.CoalesceWindow <= 0 {
		errs = append(errs, "ASYNC_RATES_COALESCE_WINDOW must be positive")
	}
	if c.ShutdownTimeout <= 0 {
		errs = append(errs, "ASYNC_RATES_SHUTDOWN_TIMEOUT must be positive")
	}
	switch c.Env {
	case "dev", "staging", "prod":
	default:
		errs = append(errs, "ASYNC_RATES_ENV must be one of: dev, staging, prod")
	}

	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

func buildConnectionString(cfg Config) string {
	user := url.QueryEscape(cfg.PostgresUser)
	password := url.QueryEscape(cfg.PostgresPassword)
	host := net.JoinHostPort(cfg.PostgresHost, strconv.Itoa(cfg.PostgresPort))
	dbName := url.QueryEscape(cfg.PostgresDBName)
	sslMode := url.QueryEscape(cfg.PostgresSSLMode)

	return fmt.Sprintf("postgres://%s:%s@%s/%s?sslmode=%s", user, password, host, dbName, sslMode)
}
