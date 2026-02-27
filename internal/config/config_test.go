package config

import (
	"strings"
	"testing"
	"time"
)

func validConfig() Config {
	return Config{
		GRPCPort:               12500,
		PostgresPort:           5432,
		DBConnectTimeout:       15 * time.Second,
		FetchRateMaxWorkers:    5,
		FetchRateMaxAttempts:   10,
		RescueStuckJobsAfter:   1 * time.Minute,
		FetchPollInterval:      2 * time.Second,
		FXBaseURL:              "https://api.example.com",
		ProviderRequestTimeout: 2 * time.Second,
		CoalesceWindow:         1 * time.Second,
		ShutdownTimeout:        10 * time.Second,
		Env:                    "prod",
	}
}

func TestValidate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		modify      func(*Config)
		wantErr     bool
		errContains string
	}{
		{
			name:    "all_defaults_valid",
			modify:  func(c *Config) {},
			wantErr: false,
		},
		{
			name:        "grpc_port_zero",
			modify:      func(c *Config) { c.GRPCPort = 0 },
			wantErr:     true,
			errContains: "ASYNC_RATES_GRPC_PORT",
		},
		{
			name:        "grpc_port_negative",
			modify:      func(c *Config) { c.GRPCPort = -1 },
			wantErr:     true,
			errContains: "ASYNC_RATES_GRPC_PORT",
		},
		{
			name:        "postgres_port_zero",
			modify:      func(c *Config) { c.PostgresPort = 0 },
			wantErr:     true,
			errContains: "ASYNC_RATES_POSTGRES_PORT",
		},
		{
			name:        "db_connect_timeout_zero",
			modify:      func(c *Config) { c.DBConnectTimeout = 0 },
			wantErr:     true,
			errContains: "ASYNC_RATES_DB_CONNECT_TIMEOUT",
		},
		{
			name:        "fetch_rate_max_workers_zero",
			modify:      func(c *Config) { c.FetchRateMaxWorkers = 0 },
			wantErr:     true,
			errContains: "ASYNC_RATES_FETCH_RATE_MAX_WORKERS",
		},
		{
			name:        "fetch_rate_max_attempts_zero",
			modify:      func(c *Config) { c.FetchRateMaxAttempts = 0 },
			wantErr:     true,
			errContains: "ASYNC_RATES_FETCH_RATE_MAX_ATTEMPTS",
		},
		{
			name:        "rescue_stuck_jobs_after_zero",
			modify:      func(c *Config) { c.RescueStuckJobsAfter = 0 },
			wantErr:     true,
			errContains: "ASYNC_RATES_RESCUE_STUCK_JOBS_AFTER",
		},
		{
			name:        "fetch_poll_interval_zero",
			modify:      func(c *Config) { c.FetchPollInterval = 0 },
			wantErr:     true,
			errContains: "ASYNC_RATES_FETCH_POLL_INTERVAL",
		},
		{
			name:        "fx_base_url_empty",
			modify:      func(c *Config) { c.FXBaseURL = "" },
			wantErr:     true,
			errContains: "ASYNC_RATES_FX_BASE_URL",
		},
		{
			name:        "provider_request_timeout_zero",
			modify:      func(c *Config) { c.ProviderRequestTimeout = 0 },
			wantErr:     true,
			errContains: "ASYNC_RATES_PROVIDER_REQUEST_TIMEOUT",
		},
		{
			name:        "coalesce_window_zero",
			modify:      func(c *Config) { c.CoalesceWindow = 0 },
			wantErr:     true,
			errContains: "ASYNC_RATES_COALESCE_WINDOW",
		},
		{
			name:        "shutdown_timeout_zero",
			modify:      func(c *Config) { c.ShutdownTimeout = 0 },
			wantErr:     true,
			errContains: "ASYNC_RATES_SHUTDOWN_TIMEOUT",
		},
		{
			name:    "env_dev",
			modify:  func(c *Config) { c.Env = "dev" },
			wantErr: false,
		},
		{
			name:    "env_staging",
			modify:  func(c *Config) { c.Env = "staging" },
			wantErr: false,
		},
		{
			name:    "env_prod",
			modify:  func(c *Config) { c.Env = "prod" },
			wantErr: false,
		},
		{
			name:        "env_invalid",
			modify:      func(c *Config) { c.Env = "production" },
			wantErr:     true,
			errContains: "ASYNC_RATES_ENV",
		},
		{
			name: "multiple_invalid_fields",
			modify: func(c *Config) {
				c.GRPCPort = 0
				c.PostgresPort = 0
				c.FXBaseURL = ""
			},
			wantErr:     true,
			errContains: "ASYNC_RATES_GRPC_PORT",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := validConfig()
			tc.modify(&cfg)
			err := cfg.validate()

			if tc.wantErr && err == nil {
				t.Fatal("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.wantErr && !strings.Contains(err.Error(), tc.errContains) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.errContains)
			}
		})
	}

	// Extra assertion for multiple_invalid_fields: all three field names present.
	t.Run("multiple_invalid_fields_all_reported", func(t *testing.T) {
		t.Parallel()
		cfg := validConfig()
		cfg.GRPCPort = 0
		cfg.PostgresPort = 0
		cfg.FXBaseURL = ""
		err := cfg.validate()
		if err == nil {
			t.Fatal("expected error")
		}
		for _, want := range []string{"ASYNC_RATES_GRPC_PORT", "ASYNC_RATES_POSTGRES_PORT", "ASYNC_RATES_FX_BASE_URL"} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("error %q does not contain %q", err.Error(), want)
			}
		}
	})
}

func TestIsDev(t *testing.T) {
	t.Parallel()

	tests := []struct {
		env  string
		want bool
	}{
		{"dev", true},
		{"staging", false},
		{"prod", false},
	}
	for _, tc := range tests {
		t.Run(tc.env, func(t *testing.T) {
			t.Parallel()
			cfg := Config{Env: tc.env}
			if got := cfg.IsDev(); got != tc.want {
				t.Errorf("IsDev() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestBuildConnectionString(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cfg  Config
		want string
	}{
		{
			name: "basic",
			cfg: Config{
				PostgresUser:     "plata",
				PostgresPassword: "plata",
				PostgresHost:     "localhost",
				PostgresPort:     5432,
				PostgresDBName:   "plata",
				PostgresSSLMode:  "disable",
			},
			want: "postgres://plata:plata@localhost:5432/plata?sslmode=disable",
		},
		{
			name: "special_chars_in_password",
			cfg: Config{
				PostgresUser:     "plata",
				PostgresPassword: "p@ss:w/rd",
				PostgresHost:     "localhost",
				PostgresPort:     5432,
				PostgresDBName:   "plata",
				PostgresSSLMode:  "disable",
			},
			want: "postgres://plata:p%40ss%3Aw%2Frd@localhost:5432/plata?sslmode=disable",
		},
		{
			name: "special_chars_in_user",
			cfg: Config{
				PostgresUser:     "user@domain",
				PostgresPassword: "pass",
				PostgresHost:     "localhost",
				PostgresPort:     5432,
				PostgresDBName:   "mydb",
				PostgresSSLMode:  "require",
			},
			want: "postgres://user%40domain:pass@localhost:5432/mydb?sslmode=require",
		},
		{
			name: "ipv6_host",
			cfg: Config{
				PostgresUser:     "plata",
				PostgresPassword: "plata",
				PostgresHost:     "::1",
				PostgresPort:     5432,
				PostgresDBName:   "plata",
				PostgresSSLMode:  "disable",
			},
			want: "postgres://plata:plata@[::1]:5432/plata?sslmode=disable",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := buildConnectionString(tc.cfg)
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}
