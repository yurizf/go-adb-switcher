// Command adbswitcher is the ADB Switcher daemon.
//
// Usage:
//
//	adbswitcher --config /etc/adbswitcher/config.yaml
//
// See docs/DEPLOYMENT.md for the full lifecycle and operational story.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/yurizf/adb-switcher/internal/config"
	"github.com/yurizf/adb-switcher/internal/server"
)

func main() {
	configPath := flag.String("config", "configs/example.yaml", "path to YAML config")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "config error:", err)
		os.Exit(2)
	}

	srv, err := server.New(cfg, server.Hooks{Logger: logger})
	if err != nil {
		fmt.Fprintln(os.Stderr, "server init error:", err)
		os.Exit(1)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	logger.Info("adbswitcher starting",
		"ingress_addr", cfg.Server.IngressAddr,
		"admin_addr", cfg.Server.AdminAddr,
		"databases", len(cfg.Databases),
	)

	if err := srv.Run(ctx); err != nil {
		logger.Error("adbswitcher exited", "error", err)
		os.Exit(1)
	}
}
