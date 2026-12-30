// Command dhtective indexes the BitTorrent DHT using outbound traffic only.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"dhtective/internal/blocklist"
	"dhtective/internal/config"
	"dhtective/internal/crawler"
	"dhtective/internal/dht"
	"dhtective/internal/metadata"
	"dhtective/internal/netguard"
	"dhtective/internal/store"
	"dhtective/internal/web"
)

// databasePath is on the container's only writable volume.
const databasePath = "/data/dhtective.db"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "dhtective:", err)
		os.Exit(1)
	}
}

func run() (err error) {
	cfg, err := config.Load(os.LookupEnv)
	if err != nil {
		return err
	}
	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))

	interfaceUp := func() error { return netguard.InterfaceUp(cfg.RequireInterface) }
	if err := interfaceUp(); err != nil {
		return fmt.Errorf("refusing to start: %w", err)
	}

	blocked := &blocklist.List{}
	if cfg.BlocklistFile != "" {
		// Starting without the user's blocklist would store unwanted names.
		if blocked, err = blocklist.Load(cfg.BlocklistFile); err != nil {
			return fmt.Errorf("refusing to start: blocklist: %w", err)
		}
	}

	index, err := store.Open(databasePath)
	if err != nil {
		return fmt.Errorf("opening the database: %w", err)
	}
	defer func() { err = errors.Join(err, index.Close()) }()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client, err := dht.Listen(dht.Config{
		Port:             cfg.DHTPort,
		QueriesPerSecond: cfg.DHTQueriesPerSecond,
		Timeout:          4 * time.Second,
		Allow:            netguard.PublicPeer,
		Log:              log,
	})
	if err != nil {
		return fmt.Errorf("opening the DHT socket: %w", err)
	}
	defer client.Close()

	listener, err := net.Listen("tcp4", net.JoinHostPort("0.0.0.0", strconv.Itoa(cfg.WebPort)))
	if err != nil {
		return fmt.Errorf("opening the web port: %w", err)
	}
	webDone := make(chan error, 1)
	go func() {
		defer stop() // neither part runs without the other
		webDone <- web.Serve(ctx, listener, web.Handler(index, cfg.AllowedHosts, log), log)
	}()

	log.Info("dhtective started", "interface", cfg.RequireInterface, "udp", client.LocalAddr(), "web", listener.Addr(),
		"queries_per_second", cfg.DHTQueriesPerSecond, "metadata_concurrency", cfg.MetadataConcurrency,
		"scrape_concurrency", cfg.ScrapeConcurrency,
		"torrents", index.Len(), "blocklist_entries", blocked.Len())

	crawler.New(crawler.Config{
		Client:              client,
		Fetch:               metadata.NewFetcher().Fetch,
		Index:               index,
		Blocked:             blocked.Blocks,
		InterfaceUp:         interfaceUp,
		Allow:               netguard.PublicPeer,
		Bootstrap:           crawler.DefaultBootstrap,
		MetadataConcurrency: cfg.MetadataConcurrency,
		ScrapeConcurrency:   cfg.ScrapeConcurrency,
		MaxFiles:            cfg.MaxFilesPerTorrent,
		CheckInterval:       2 * time.Second,
		RetryInterval:       15 * time.Second,
		LogInterval:         cfg.LogInterval,
		Log:                 log,
	}).Run(ctx)

	if err := <-webDone; err != nil {
		return fmt.Errorf("web interface: %w", err)
	}
	log.Info("dhtective stopped")
	return nil
}
