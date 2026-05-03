// Package config loads and validates the YAML configuration file.
//
// The schema is intentionally narrow: only fields that the operator must
// own. Hot-reloadable runtime state (registered databases, log level)
// can be mutated through the admin API and is documented in
// docs/DEPLOYMENT.md §2.
package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/yurizf/adb-switcher/internal/task"
)

// Config is the root of the YAML document.
type Config struct {
	Server    ServerConfig     `yaml:"server"`
	Queue     QueueConfig      `yaml:"queue"`
	Callback  CallbackConfig   `yaml:"callback"`
	Databases []DatabaseSpec   `yaml:"databases"`
	Logging   LoggingConfig    `yaml:"logging"`
	Metrics   MetricsConfig    `yaml:"metrics"`
}

type ServerConfig struct {
	IngressAddr          string `yaml:"ingress_addr"`
	AdminAddr            string `yaml:"admin_addr"`
	ShutdownGraceSeconds int    `yaml:"shutdown_grace_seconds"`
}

type QueueConfig struct {
	MaxDepthPerPriority map[task.Priority]int `yaml:"max_depth_per_priority"`
	DispatcherWeights   map[task.Priority]int `yaml:"dispatcher_weights"`
}

type CallbackConfig struct {
	RequestTimeoutSeconds   int `yaml:"request_timeout_seconds"`
	MaxRetries              int `yaml:"max_retries"`
	RetryInitialBackoffMS   int `yaml:"retry_initial_backoff_ms"`
	RetryMaxBackoffMS       int `yaml:"retry_max_backoff_ms"`
	MaxConcurrentDeliveries int `yaml:"max_concurrent_deliveries"`
}

// DatabaseSpec is the per-database configuration. A copy of this struct is
// what the admin API accepts as JSON when adding a database at runtime.
type DatabaseSpec struct {
	Name                   string `yaml:"name"                       json:"name"`
	Driver                 string `yaml:"driver"                     json:"driver"`
	DSN                    string `yaml:"dsn"                        json:"dsn"`
	MaxOpenConns           int    `yaml:"max_open_conns"             json:"max_open_conns"`
	MaxIdleConns           int    `yaml:"max_idle_conns"             json:"max_idle_conns"`
	ConnMaxLifetimeSeconds int    `yaml:"conn_max_lifetime_seconds"  json:"conn_max_lifetime_seconds"`
	RateLimitPerSecond     int    `yaml:"rate_limit_per_second"      json:"rate_limit_per_second"`
	StatementTimeoutSeconds int   `yaml:"statement_timeout_seconds"  json:"statement_timeout_seconds"`
}

type LoggingConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

type MetricsConfig struct {
	Enabled bool   `yaml:"enabled"`
	Path    string `yaml:"path"`
}

// Defaults returns a Config populated with reasonable defaults so that
// missing YAML fields don't yield zero values that would deadlock the
// runtime.
func Defaults() Config {
	return Config{
		Server: ServerConfig{
			IngressAddr:          ":8080",
			AdminAddr:            ":8081",
			ShutdownGraceSeconds: 30,
		},
		Queue: QueueConfig{
			MaxDepthPerPriority: map[task.Priority]int{
				1: 1000, 2: 1000, 3: 2000, 4: 2000, 5: 4000,
				6: 4000, 7: 4000, 8: 8000, 9: 8000, 10: 8000,
			},
			DispatcherWeights: map[task.Priority]int{
				1: 1, 2: 1, 3: 2, 4: 3, 5: 5,
				6: 8, 7: 13, 8: 21, 9: 34, 10: 55,
			},
		},
		Callback: CallbackConfig{
			RequestTimeoutSeconds:   10,
			MaxRetries:              3,
			RetryInitialBackoffMS:   200,
			RetryMaxBackoffMS:       5000,
			MaxConcurrentDeliveries: 64,
		},
		Logging: LoggingConfig{Level: "info", Format: "json"},
		Metrics: MetricsConfig{Enabled: true, Path: "/metrics"},
	}
}

// Load reads, parses, and validates the YAML config at path. Defaults are
// merged in for any field the YAML omitted.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: read %q: %w", path, err)
	}
	cfg := Defaults()
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return nil, fmt.Errorf("config: parse %q: %w", path, err)
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("config: validate %q: %w", path, err)
	}
	return &cfg, nil
}

// Validate checks invariants that schema typing alone cannot enforce.
func (c *Config) Validate() error {
	if c.Server.IngressAddr == "" {
		return fmt.Errorf("server.ingress_addr required")
	}
	if c.Server.AdminAddr == "" {
		return fmt.Errorf("server.admin_addr required")
	}
	if c.Server.IngressAddr == c.Server.AdminAddr {
		return fmt.Errorf("server.ingress_addr and server.admin_addr must differ")
	}
	for p := task.MinPriority; p <= task.MaxPriority; p++ {
		if _, ok := c.Queue.MaxDepthPerPriority[p]; !ok {
			return fmt.Errorf("queue.max_depth_per_priority missing entry for priority %d", p)
		}
		if _, ok := c.Queue.DispatcherWeights[p]; !ok {
			return fmt.Errorf("queue.dispatcher_weights missing entry for priority %d", p)
		}
	}
	seen := make(map[string]struct{}, len(c.Databases))
	for i, db := range c.Databases {
		if db.Name == "" {
			return fmt.Errorf("databases[%d].name required", i)
		}
		if _, dup := seen[db.Name]; dup {
			return fmt.Errorf("databases[%d].name %q is duplicate", i, db.Name)
		}
		seen[db.Name] = struct{}{}
		if db.Driver == "" {
			return fmt.Errorf("databases[%d].driver required", i)
		}
		if db.DSN == "" {
			return fmt.Errorf("databases[%d].dsn required", i)
		}
		if db.MaxOpenConns <= 0 {
			return fmt.Errorf("databases[%d].max_open_conns must be > 0", i)
		}
	}
	return nil
}

// ShutdownGrace returns the configured grace period as a time.Duration.
func (c *Config) ShutdownGrace() time.Duration {
	return time.Duration(c.Server.ShutdownGraceSeconds) * time.Second
}
