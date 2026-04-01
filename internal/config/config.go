package config

import (
	"os"
	"strconv"
)

// Config holds all runtime configuration loaded from environment variables.
// Every process (server, worker, scheduler) calls Load() once at startup.
type Config struct {
	RedisAddr   string
	PostgresDSN string
	WorkerCount int
	MaxRetries  int
	LogLevel    string
	ServerAddr  string
}

func Load() Config {
	return Config{
		RedisAddr:   getEnv("REDIS_ADDR", "localhost:6379"),
		PostgresDSN: getEnv("POSTGRES_DSN", "postgres://queued:queued@localhost:5432/queued?sslmode=disable"),
		WorkerCount: getEnvInt("WORKER_COUNT", 4),
		MaxRetries:  getEnvInt("MAX_RETRIES", 3),
		LogLevel:    getEnv("LOG_LEVEL", "info"),
		ServerAddr:  getEnv("SERVER_ADDR", ":8080"),
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}
