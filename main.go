package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

type counters struct {
	saved, dropped, reconnects atomic.Int64
}

func channels(raw string) (string, error) {
	login := regexp.MustCompile(`^[a-z0-9_]+$`)
	seen := make(map[string]bool)
	var names []string
	for _, name := range strings.Split(raw, ",") {
		name = strings.TrimPrefix(strings.ToLower(strings.TrimSpace(name)), "#")
		if name == "" || seen[name] {
			continue
		}
		if !login.MatchString(name) {
			return "", fmt.Errorf("invalid channel %q", name)
		}
		seen[name] = true
		names = append(names, "#"+name)
	}
	if len(names) == 0 {
		return "", errors.New("set -channels or CHANNELS")
	}
	return strings.Join(names, ","), nil
}

func main() {
	if err := run(); err != nil {
		slog.Error("chat logger stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	path := os.Getenv("DB_PATH")
	if path == "" {
		path = "./chat.db"
	}
	flag.StringVar(&path, "db", path, "SQLite file")
	raw := flag.String("channels", os.Getenv("CHANNELS"), "comma-separated Twitch logins")
	size := flag.Int("batch-size", 500, "messages per transaction")
	interval := flag.Duration("flush-interval", 2*time.Second, "maximum time between flushes")
	flag.Parse()
	if flag.NArg() != 0 || path == "" || *size <= 0 || *interval <= 0 {
		return errors.New("expected flags only, a database path and positive batch size and flush interval")
	}
	join, err := channels(*raw)
	if err != nil {
		return err
	}
	db, err := openDB(path)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var stats counters
	messages := make(chan message, 10000)
	slog.Info("starting", "channels", join, "db", path)
	go listen(ctx, join, messages, &stats)
	go func() {
		tick := time.NewTicker(5 * time.Minute)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				slog.Info("heartbeat", "saved", stats.saved.Load(), "dropped", stats.dropped.Load(), "reconnects", stats.reconnects.Load())
			}
		}
	}()
	return writeMessages(db, messages, *size, *interval, &stats)
}
