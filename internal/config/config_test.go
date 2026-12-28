package config

import (
	"log/slog"
	"testing"
	"time"
)

func load(env map[string]string) (Config, error) {
	return Load(func(k string) (string, bool) { v, ok := env[k]; return v, ok })
}

func TestDefaults(t *testing.T) {
	cfg, err := load(nil)
	if err != nil {
		t.Fatal(err)
	}
	want := Config{
		RequireInterface: "tun0", DHTQueriesPerSecond: 100,
		MetadataConcurrency: 64, MaxFilesPerTorrent: 100, LogInterval: 30 * time.Second,
	}
	if cfg != want {
		t.Fatalf("got %+v, want %+v", cfg, want)
	}
}

func TestOverrides(t *testing.T) {
	cfg, err := load(map[string]string{
		"REQUIRE_INTERFACE": "wg0", "DHT_PORT": "7000", "DHT_QPS": "5",
		"METADATA_CONCURRENCY": "3", "MAX_FILES_PER_TORRENT": "7", "BLOCKLIST_FILE": "/b", "LOG_INTERVAL": "1m", "LOG_LEVEL": "debug",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := Config{"wg0", 7000, 5, 3, 7, "/b", time.Minute, slog.LevelDebug}
	if cfg != want {
		t.Fatalf("got %+v, want %+v", cfg, want)
	}
}

func TestInvalid(t *testing.T) {
	for name, value := range map[string]string{
		"REQUIRE_INTERFACE": "", "DHT_PORT": "70000", "DHT_QPS": "0",
		"METADATA_CONCURRENCY": "many", "MAX_FILES_PER_TORRENT": "0", "LOG_INTERVAL": "5", "LOG_LEVEL": "loud",
	} {
		if _, err := load(map[string]string{name: value}); err == nil {
			t.Errorf("%s=%q was accepted", name, value)
		}
	}
}
