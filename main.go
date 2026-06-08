package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// Minimum reported bytes per user per push interval — filters idle noise,
// matching sukad's node_report_min_traffic behavior.
const minReportBytes = 1024

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg, err := LoadConfig()
	if err != nil {
		logger.Error("config error", "err", err)
		os.Exit(1)
	}
	logger.Info("starting kiru-agent", "api_host", cfg.APIHost, "node_id", cfg.NodeID)

	client := NewPanelClient(cfg)
	node := newSnellNode(logger)
	defer node.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Initial bring-up: keep retrying until the panel is reachable.
	var lastCfg *NodeConfig
	var lastUsers []PanelUser
	pull := 60 * time.Second
	push := 60 * time.Second

	for {
		nc, _, err := client.GetConfig(ctx)
		if err != nil {
			logger.Warn("initial config fetch failed, retrying", "err", err)
			if sleep(ctx, 5*time.Second) {
				return
			}
			continue
		}
		users, _, err := client.GetUsers(ctx)
		if err != nil {
			logger.Warn("initial user fetch failed, retrying", "err", err)
			if sleep(ctx, 5*time.Second) {
				return
			}
			continue
		}
		lastCfg, lastUsers = nc, users
		pull, push = intervals(nc)
		if err := node.Apply(nc, users); err != nil {
			logger.Error("apply node config failed", "err", err)
		}
		break
	}

	pullTicker := time.NewTicker(pull)
	pushTicker := time.NewTicker(push)
	defer pullTicker.Stop()
	defer pushTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			logger.Info("shutting down")
			return

		case <-pullTicker.C:
			changed := false
			if nc, ok, err := client.GetConfig(ctx); err != nil {
				logger.Warn("config pull failed", "err", err)
			} else if ok {
				lastCfg = nc
				changed = true
				if p, q := intervals(nc); p != pull || q != push {
					pull, push = p, q
					pullTicker.Reset(pull)
					pushTicker.Reset(push)
				}
			}
			if us, ok, err := client.GetUsers(ctx); err != nil {
				logger.Warn("user pull failed", "err", err)
			} else if ok {
				lastUsers = us
				changed = true
			}
			if changed && lastCfg != nil {
				if err := node.Apply(lastCfg, lastUsers); err != nil {
					logger.Error("apply node config failed", "err", err)
				}
			}

		case <-pushTicker.C:
			deltas := node.CollectTraffic(minReportBytes)
			if err := client.ReportTraffic(ctx, deltas); err != nil {
				logger.Warn("traffic report failed", "err", err)
			}
			online := make(map[int]int, len(deltas))
			for _, d := range deltas {
				online[d.UserID] = 1
			}
			if err := client.Heartbeat(ctx, online); err != nil {
				logger.Warn("heartbeat failed", "err", err)
			}
		}
	}
}

func intervals(nc *NodeConfig) (pull, push time.Duration) {
	pull, push = 60*time.Second, 60*time.Second
	if nc.PullInterval > 0 {
		pull = time.Duration(nc.PullInterval) * time.Second
	}
	if nc.PushInterval > 0 {
		push = time.Duration(nc.PushInterval) * time.Second
	}
	return
}

// sleep waits d or until ctx is cancelled. Returns true if cancelled.
func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return true
	case <-time.After(d):
		return false
	}
}
