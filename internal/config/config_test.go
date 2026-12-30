package config

import (
	"log/slog"
	"reflect"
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
		MetadataConcurrency: 64, ScrapeConcurrency: 128, MaxFilesPerTorrent: 100, LogInterval: 30 * time.Second,
		WebPort: 8075, AllowedHosts: []string{"localhost", "127.0.0.1"},
	}
	if !reflect.DeepEqual(cfg, want) {
		t.Fatalf("got %+v, want %+v", cfg, want)
	}
}

func TestOverrides(t *testing.T) {
	cfg, err := load(map[string]string{
		"REQUIRE_INTERFACE": "wg0", "DHT_PORT": "7000", "DHT_QPS": "5",
		"METADATA_CONCURRENCY": "3", "SCRAPE_CONCURRENCY": "4", "MAX_FILES_PER_TORRENT": "7", "BLOCKLIST_FILE": "/b",
		"WEB_PORT": "81", "ALLOWED_HOSTS": "Search.Example., 10.0.0.1",
		"LOG_INTERVAL": "1m", "LOG_LEVEL": "debug",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := Config{"wg0", 7000, 5, 3, 4, 7, "/b", 81, []string{"search.example", "10.0.0.1"}, time.Minute, slog.LevelDebug}
	if !reflect.DeepEqual(cfg, want) {
		t.Fatalf("got %+v, want %+v", cfg, want)
	}
}

func TestInvalid(t *testing.T) {
	for name, value := range map[string]string{
		"REQUIRE_INTERFACE": "", "DHT_PORT": "70000", "DHT_QPS": "0",
		"METADATA_CONCURRENCY": "many", "SCRAPE_CONCURRENCY": "0", "MAX_FILES_PER_TORRENT": "0",
		"WEB_PORT": "0", "ALLOWED_HOSTS": "http://x", "LOG_INTERVAL": "5", "LOG_LEVEL": "loud",
	} {
		if _, err := load(map[string]string{name: value}); err == nil {
			t.Errorf("%s=%q was accepted", name, value)
		}
	}
}
