package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/missuo/opensnell/components/snell"
)

// snellNode owns one OpenSnell multi-user server plus its user store and
// traffic counter. Ported from sukad/core/snell.go, stripped of the Xray /
// limiter machinery — quota & expiry live in the panel, so the agent only
// needs to (a) serve the current user set and (b) meter bytes per user.
type snellNode struct {
	logger  *slog.Logger
	store   *snell.StaticUserStore
	traffic *TrafficCounter

	mu      sync.Mutex
	cfg     *NodeConfig
	server  *snell.Server
	cancel  context.CancelFunc
	done    chan struct{}
	started bool
}

func newSnellNode(logger *slog.Logger) *snellNode {
	return &snellNode{
		logger:  logger,
		store:   snell.NewStaticUserStore(nil),
		traffic: NewTrafficCounter(),
	}
}

// Apply reconciles the node to the latest config + user set. It (re)starts
// the listener when the transport-affecting config changes, and always
// refreshes the user store snapshot.
func (n *snellNode) Apply(cfg *NodeConfig, users []PanelUser) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.store.SetUsers(toSnellUsers(users))

	if !cfg.Enabled || cfg.ServerPort == 0 {
		// Disabled or unconfigured node: stop serving.
		n.stopLocked()
		n.cfg = cfg
		return nil
	}

	if n.started && !transportChanged(n.cfg, cfg) {
		n.cfg = cfg
		return nil
	}

	n.stopLocked()
	n.cfg = cfg
	return n.startLocked()
}

// SetUsers refreshes only the user store (cheap pull path).
func (n *snellNode) SetUsers(users []PanelUser) {
	n.store.SetUsers(toSnellUsers(users))
}

func (n *snellNode) startLocked() error {
	cfg := n.cfg
	listen := net.JoinHostPort("0.0.0.0", strconv.Itoa(cfg.ServerPort))
	scfg := snell.ServerConfig{
		Listen:      listen,
		UserStore:   n.store,
		ObfsMode:    normalizeObfs(cfg.Obfs),
		UDP:         cfg.UDP,
		QUIC:        cfg.QUIC,
		IPv6:        cfg.IPv6,
		TFO:         cfg.TFO,
		DNS:         cfg.DNS,
		DialTimeout: 5 * time.Second,
		OnAuthorize: n.onAuthorize,
	}
	srv, err := snell.NewServer(scfg, n.logger)
	if err != nil {
		return fmt.Errorf("new snell server: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := srv.ListenAndServe(ctx); err != nil && !errors.Is(err, context.Canceled) {
			n.logger.Error("snell server exited", "err", err)
		}
	}()
	n.server = srv
	n.cancel = cancel
	n.done = done
	n.started = true
	n.logger.Info("snell node started", "listen", listen, "users", n.store.Len(),
		"obfs", scfg.ObfsMode, "quic", scfg.QUIC, "udp", scfg.UDP, "tfo", scfg.TFO)
	return nil
}

func (n *snellNode) stopLocked() {
	if !n.started {
		return
	}
	if n.cancel != nil {
		n.cancel()
	}
	if n.done != nil {
		select {
		case <-n.done:
		case <-time.After(3 * time.Second):
			n.logger.Warn("snell listener did not exit within 3s")
		}
	}
	n.started = false
	n.server = nil
	n.cancel = nil
	n.done = nil
}

func (n *snellNode) Close() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.stopLocked()
}

// onAuthorize meters the upstream conn per user. info.User is the user id as
// a string (see toSnellUsers); we use it as the counter key.
func (n *snellNode) onAuthorize(ctx context.Context, info snell.ConnContext, dialer snell.ContextDialer) (net.Conn, error) {
	upstream, err := dialer.DialContext(ctx, "tcp", info.Target)
	if err != nil {
		return nil, err
	}
	return &meteredConn{Conn: upstream, user: info.User, traffic: n.traffic}, nil
}

// CollectTraffic drains accumulated deltas for reporting. minBytes filters
// idle-noise. The counter key is the user id as a string.
func (n *snellNode) CollectTraffic(minBytes int64) []UserTraffic {
	return n.traffic.Drain(minBytes, func(key string) (int, bool) {
		id, err := strconv.Atoi(key)
		if err != nil {
			return 0, false
		}
		return id, true
	})
}

// meteredConn counts bytes in both directions. Writes to upstream are the
// client's upload; reads from upstream are the client's download.
type meteredConn struct {
	net.Conn
	user    string
	traffic *TrafficCounter
}

func (c *meteredConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.traffic.Rx(c.user, n)
	}
	return n, err
}

func (c *meteredConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.traffic.Tx(c.user, n)
	}
	return n, err
}

func toSnellUsers(users []PanelUser) []snell.User {
	out := make([]snell.User, 0, len(users))
	for _, u := range users {
		out = append(out, snell.User{Name: strconv.Itoa(u.ID), PSK: []byte(u.PSK)})
	}
	return out
}

// transportChanged reports whether listener-affecting fields differ, i.e.
// whether the server must be rebuilt.
func transportChanged(a, b *NodeConfig) bool {
	if a == nil || b == nil {
		return true
	}
	if a.ServerPort != b.ServerPort || a.Obfs != b.Obfs || a.UDP != b.UDP ||
		a.QUIC != b.QUIC || a.IPv6 != b.IPv6 || a.TFO != b.TFO {
		return true
	}
	if len(a.DNS) != len(b.DNS) {
		return true
	}
	for i := range a.DNS {
		if a.DNS[i] != b.DNS[i] {
			return true
		}
	}
	return false
}

func normalizeObfs(s string) string {
	switch s {
	case "http", "tls":
		return s
	default:
		return "off"
	}
}
