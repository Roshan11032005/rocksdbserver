package config

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"strings"
)

// Config holds all runtime configuration for the server.
type Config struct {
	HTTPPort string
	GRPCPort string
	DataDir  string
}

// defaults are used when neither .env nor environment variables provide a value.
var defaults = Config{
	HTTPPort: "9001",
	GRPCPort: "9002",
	DataDir:  "/data/rocksdb",
}

// Load reads configuration in the following priority order (highest to lowest):
//  1. Existing environment variables
//  2. Values from .env file (if present)
//  3. Built-in defaults
func Load() (*Config, error) {
	if err := loadDotEnv(".env"); err != nil {
		return nil, fmt.Errorf("config: loading .env: %w", err)
	}

	cfg := &Config{
		HTTPPort: envOr("HTTP_PORT", defaults.HTTPPort),
		GRPCPort: envOr("GRPC_PORT", defaults.GRPCPort),
		DataDir:  envOr("DATA_DIR", defaults.DataDir),
	}

	log.Printf("[config] HTTP_PORT=%s  GRPC_PORT=%s  DATA_DIR=%s",
		cfg.HTTPPort, cfg.GRPCPort, cfg.DataDir)

	return cfg, nil
}

// loadDotEnv parses a KEY=VALUE file and sets any keys that are not already
// present in the environment. It is not an error if the file does not exist.
func loadDotEnv(path string) error {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil // silently skip — .env is optional
	}
	if err != nil {
		return err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	lineNum := 0

	for scanner.Scan() {
		lineNum++
		line := strings.TrimSpace(scanner.Text())

		// Skip blank lines and comments
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		key, val, found := strings.Cut(line, "=")
		if !found {
			log.Printf("[config] .env line %d: skipping malformed entry %q", lineNum, line)
			continue
		}

		key = strings.TrimSpace(key)
		val = strings.TrimSpace(val)
		val = stripQuotes(val)

		// Only set if the variable isn't already in the environment.
		// This preserves values injected by Docker / Kubernetes / the shell.
		if os.Getenv(key) == "" {
			if err := os.Setenv(key, val); err != nil {
				return fmt.Errorf("setenv %s: %w", key, err)
			}
		}
	}

	return scanner.Err()
}

// envOr returns the environment variable value, or fallback if it is unset/empty.
func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// stripQuotes removes surrounding single or double quotes from a value.
func stripQuotes(s string) string {
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') ||
			(s[0] == '\'' && s[len(s)-1] == '\'') {
			return s[1 : len(s)-1]
		}
	}
	return s
}