package config

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	Server   ServerConfig   `json:"server"`
	Postgres PostgresConfig `json:"postgres"`
	Redis    RedisConfig    `json:"redis"`
	Scheduler SchedulerConfig `json:"scheduler"`
	Worker   WorkerConfig   `json:"worker"`
	Security SecurityConfig `json:"security"`
	Observability ObservabilityConfig `json:"observability"`
}

type ServerConfig struct {
	HTTPPort    int    `json:"http_port"`
	GRPCPort    int    `json:"grpc_port"`
	Host        string `json:"host"`
	HTTPTimeout time.Duration `json:"http_timeout"`
}

type PostgresConfig struct {
	Host            string        `json:"host"`
	Port            int           `json:"port"`
	User            string        `json:"user"`
	Password        string        `json:"password"`
	DBName          string        `json:"dbname"`
	SSLMode         string        `json:"sslmode"`
	MaxOpenConns    int           `json:"max_open_conns"`
	MaxIdleConns    int           `json:"max_idle_conns"`
	ConnMaxLifetime time.Duration `json:"conn_max_lifetime"`
}

func (p PostgresConfig) DSN() string {
	return fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=%s sslmode=%s",
		p.Host, p.Port, p.User, p.Password, p.DBName, p.SSLMode,
	)
}

type RedisConfig struct {
	Addr            string        `json:"addr"`
	Password        string        `json:"password"`
	DB              int           `json:"db"`
	MaxRetries      int           `json:"max_retries"`
	PoolSize        int           `json:"pool_size"`
	ReadTimeout     time.Duration `json:"read_timeout"`
	WriteTimeout    time.Duration `json:"write_timeout"`
	DialTimeout     time.Duration `json:"dial_timeout"`
}

type SchedulerConfig struct {
	ID                    string        `json:"id"`
	PollInterval          time.Duration `json:"poll_interval"`
	LeaseDuration         time.Duration `json:"lease_duration"`
	LeaseRenewInterval    time.Duration `json:"lease_renew_interval"`
	HeartbeatTimeout      time.Duration `json:"heartbeat_timeout"`
	TaskReclaimInterval   time.Duration `json:"task_reclaim_interval"`
	DelayedPollInterval   time.Duration `json:"delayed_poll_interval"`
	MaxConcurrentJobs     int           `json:"max_concurrent_jobs"`
	BatchSize             int           `json:"batch_size"`
}

type WorkerConfig struct {
	ID                    string        `json:"id"`
	HeartbeatInterval     time.Duration `json:"heartbeat_interval"`
	Concurrency           int           `json:"concurrency"`
	PollTimeout           time.Duration `json:"poll_timeout"`
	ShutdownTimeout       time.Duration `json:"shutdown_timeout"`
	MaxRetries            int           `json:"max_retries"`
	GracefulDrainTimeout  time.Duration `json:"graceful_drain_timeout"`
}

type SecurityConfig struct {
	AuthEnabled     bool   `json:"auth_enabled"`
	APIKeyHeader    string `json:"api_key_header"`
	JWTSecret       string `json:"jwt_secret"`
	TLSEnabled      bool   `json:"tls_enabled"`
	TLSCertFile     string `json:"tls_cert_file"`
	TLSKeyFile      string `json:"tls_key_file"`
	TLSCAFile       string `json:"tls_ca_file"`
	MTLSEnabled      bool   `json:"mtls_enabled"`
	RateLimitRPS    int    `json:"rate_limit_rps"`
	PayloadMaxBytes int64  `json:"payload_max_bytes"`
}

type ObservabilityConfig struct {
	MetricsPort    int           `json:"metrics_port"`
	TracingEnabled bool          `json:"tracing_enabled"`
	TracingURL     string        `json:"tracing_url"`
	LogLevel       string        `json:"log_level"`
	LogFormat      string        `json:"log_format"`
}

func Load() (*Config, error) {
	cfg := &Config{
		Server: ServerConfig{
			HTTPPort:    getEnvInt("HTTP_PORT", 8080),
			GRPCPort:    getEnvInt("GRPC_PORT", 9090),
			Host:        getEnv("HOST", "0.0.0.0"),
			HTTPTimeout: getEnvDuration("HTTP_TIMEOUT", 30*time.Second),
		},
		Postgres: PostgresConfig{
			Host:            getEnv("POSTGRES_HOST", "localhost"),
			Port:            getEnvInt("POSTGRES_PORT", 5432),
			User:            getEnv("POSTGRES_USER", "scheduler"),
			Password:        getEnv("POSTGRES_PASSWORD", "scheduler"),
			DBName:          getEnv("POSTGRES_DB", "scheduler"),
			SSLMode:         getEnv("POSTGRES_SSLMODE", "disable"),
			MaxOpenConns:    getEnvInt("POSTGRES_MAX_OPEN_CONNS", 25),
			MaxIdleConns:    getEnvInt("POSTGRES_MAX_IDLE_CONNS", 5),
			ConnMaxLifetime: getEnvDuration("POSTGRES_CONN_MAX_LIFETIME", 5*time.Minute),
		},
		Redis: RedisConfig{
			Addr:         getEnv("REDIS_ADDR", "localhost:6379"),
			Password:     getEnv("REDIS_PASSWORD", ""),
			DB:           getEnvInt("REDIS_DB", 0),
			MaxRetries:   getEnvInt("REDIS_MAX_RETRIES", 3),
			PoolSize:     getEnvInt("REDIS_POOL_SIZE", 20),
			ReadTimeout:  getEnvDuration("REDIS_READ_TIMEOUT", 3*time.Second),
			WriteTimeout: getEnvDuration("REDIS_WRITE_TIMEOUT", 3*time.Second),
			DialTimeout:  getEnvDuration("REDIS_DIAL_TIMEOUT", 5*time.Second),
		},
		Scheduler: SchedulerConfig{
			ID:                  getEnv("SCHEDULER_ID", "scheduler-1"),
			PollInterval:        getEnvDuration("SCHEDULER_POLL_INTERVAL", 200*time.Millisecond),
			LeaseDuration:       getEnvDuration("SCHEDULER_LEASE_DURATION", 15*time.Second),
			LeaseRenewInterval:  getEnvDuration("SCHEDULER_LEASE_RENEW_INTERVAL", 5*time.Second),
			HeartbeatTimeout:    getEnvDuration("SCHEDULER_HEARTBEAT_TIMEOUT", 30*time.Second),
			TaskReclaimInterval: getEnvDuration("SCHEDULER_TASK_RECLAIM_INTERVAL", 10*time.Second),
			DelayedPollInterval: getEnvDuration("SCHEDULER_DELAYED_POLL_INTERVAL", 1*time.Second),
			MaxConcurrentJobs:   getEnvInt("SCHEDULER_MAX_CONCURRENT_JOBS", 1000),
			BatchSize:           getEnvInt("SCHEDULER_BATCH_SIZE", 50),
		},
		Worker: WorkerConfig{
			ID:                   getEnv("WORKER_ID", ""),
			HeartbeatInterval:    getEnvDuration("WORKER_HEARTBEAT_INTERVAL", 5*time.Second),
			Concurrency:          getEnvInt("WORKER_CONCURRENCY", 10),
			PollTimeout:          getEnvDuration("WORKER_POLL_TIMEOUT", 5*time.Second),
			ShutdownTimeout:      getEnvDuration("WORKER_SHUTDOWN_TIMEOUT", 30*time.Second),
			MaxRetries:           getEnvInt("WORKER_MAX_RETRIES", 3),
			GracefulDrainTimeout: getEnvDuration("WORKER_DRAIN_TIMEOUT", 60*time.Second),
		},
		Security: SecurityConfig{
			AuthEnabled:     getEnvBool("AUTH_ENABLED", false),
			APIKeyHeader:    getEnv("API_KEY_HEADER", "X-API-Key"),
			JWTSecret:       getEnv("JWT_SECRET", ""),
			TLSEnabled:      getEnvBool("TLS_ENABLED", false),
			TLSCertFile:     getEnv("TLS_CERT_FILE", ""),
			TLSKeyFile:      getEnv("TLS_KEY_FILE", ""),
			TLSCAFile:       getEnv("TLS_CA_FILE", ""),
			RateLimitRPS:    getEnvInt("RATE_LIMIT_RPS", 1000),
			PayloadMaxBytes: getEnvInt64("PAYLOAD_MAX_BYTES", 1<<20), // 1MB
		},
		Observability: ObservabilityConfig{
			MetricsPort:    getEnvInt("METRICS_PORT", 9091),
			TracingEnabled: getEnvBool("TRACING_ENABLED", false),
			TracingURL:     getEnv("TRACING_URL", "http://localhost:4318"),
			LogLevel:       getEnv("LOG_LEVEL", "info"),
			LogFormat:      getEnv("LOG_FORMAT", "json"),
		},
	}

	if file := getEnv("CONFIG_FILE", ""); file != "" {
		if err := loadFile(file, cfg); err != nil {
			return nil, fmt.Errorf("load config file: %w", err)
		}
	}

	return cfg, nil
}

func loadFile(path string, cfg *Config) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, cfg)
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if i, err := strconv.Atoi(v); err == nil {
			return i
		}
	}
	return fallback
}

func getEnvInt64(key string, fallback int64) int64 {
	if v := os.Getenv(key); v != "" {
		if i, err := strconv.ParseInt(v, 10, 64); err == nil {
			return i
		}
	}
	return fallback
}

func getEnvBool(key string, fallback bool) bool {
	if v := os.Getenv(key); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return fallback
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return fallback
}
