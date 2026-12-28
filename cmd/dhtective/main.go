// Command dhtective indexes the BitTorrent DHT using outbound traffic only.
package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"dhtective/internal/config"
	"dhtective/internal/crawler"
	"dhtective/internal/dht"
	"dhtective/internal/metadata"
	"dhtective/internal/netguard"
	"dhtective/internal/wire"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "dhtective:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.LookupEnv)
	if err != nil {
		return err
	}
	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))

	interfaceUp := func() error { return netguard.InterfaceUp(cfg.RequireInterface) }
	if err := interfaceUp(); err != nil {
		return fmt.Errorf("refusing to start: %w", err)
	}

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

	log.Info("dhtective started", "interface", cfg.RequireInterface, "udp", client.LocalAddr(),
		"queries_per_second", cfg.DHTQueriesPerSecond, "metadata_concurrency", cfg.MetadataConcurrency)

	crawler.New(crawler.Config{
		Client: client,
		Fetch:  metadata.NewFetcher().Fetch,
		Found: func(hash wire.Hash, info *metadata.Info) {
			log.Debug("found", "hash", hex.EncodeToString(hash[:]), "name", info.Name,
				"size", info.Size, "files", info.FileCount)
		},
		InterfaceUp:         interfaceUp,
		Allow:               netguard.PublicPeer,
		Bootstrap:           crawler.DefaultBootstrap,
		MetadataConcurrency: cfg.MetadataConcurrency,
		CheckInterval:       2 * time.Second,
		RetryInterval:       15 * time.Second,
		LogInterval:         cfg.LogInterval,
		Log:                 log,
	}).Run(ctx)

	log.Info("dhtective stopped")
	return nil
}
