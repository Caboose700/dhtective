// Package config reads dhtective's settings from environment variables.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"
)

// Config holds all settings. The zero value is not usable; call Load.
type Config struct {
	RequireInterface    string
	DHTPort             int // 0 lets the OS choose
	DHTQueriesPerSecond int
	MetadataConcurrency int
	MaxFilesPerTorrent  int    // files stored; the largest are kept
	BlocklistFile       string // empty for none
	LogInterval         time.Duration
	LogLevel            slog.Level
}

// Load reads the settings through lookup, which is normally os.LookupEnv.
func Load(lookup func(string) (string, bool)) (Config, error) {
	cfg := Config{RequireInterface: "tun0", LogInterval: 30 * time.Second}
	var errs []error

	if v, ok := lookup("REQUIRE_INTERFACE"); ok {
		if v == "" {
			errs = append(errs, errors.New("REQUIRE_INTERFACE must not be empty"))
		}
		cfg.RequireInterface = v
	}

	cfg.BlocklistFile, _ = lookup("BLOCKLIST_FILE")

	integer := func(name string, def, lowest, highest int) int {
		v, ok := lookup(name)
		if !ok || v == "" {
			return def
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < lowest || n > highest {
			errs = append(errs, fmt.Errorf("%s must be a number from %d to %d, not %q", name, lowest, highest, v))
			return def
		}
		return n
	}
	cfg.DHTPort = integer("DHT_PORT", 0, 0, 65535)
	cfg.DHTQueriesPerSecond = integer("DHT_QPS", 100, 1, 2000)
	cfg.MetadataConcurrency = integer("METADATA_CONCURRENCY", 64, 1, 512)
	cfg.MaxFilesPerTorrent = integer("MAX_FILES_PER_TORRENT", 100, 1, 100_000)

	if v, ok := lookup("LOG_INTERVAL"); ok && v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < time.Second {
			errs = append(errs, fmt.Errorf("LOG_INTERVAL must be a duration of at least 1s, not %q", v))
		} else {
			cfg.LogInterval = d
		}
	}
	if v, ok := lookup("LOG_LEVEL"); ok && v != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(v)); err != nil {
			errs = append(errs, fmt.Errorf("LOG_LEVEL must be debug, info, warn or error, not %q", v))
		}
	}
	return cfg, errors.Join(errs...)
}
