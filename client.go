package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// PanelClient talks to the Kiru panel's /api/node endpoints. It mirrors the
// ETag/304 caching pattern from sukad/api/sukashi (GetNodeInfo / GetUserList)
// so unchanged config/user lists are cheap to poll.
type PanelClient struct {
	http      *http.Client
	base      string
	nodeID    int
	token     string
	cfgEtag   string
	usersEtag string
}

func NewPanelClient(cfg *Config) *PanelClient {
	return &PanelClient{
		http:   &http.Client{Timeout: 15 * time.Second},
		base:   cfg.APIHost,
		nodeID: cfg.NodeID,
		token:  cfg.Token,
	}
}

// NodeConfig is the snell server config pushed by the panel /api/node/config.
type NodeConfig struct {
	ServerPort   int      `json:"server_port"`
	Version      string   `json:"version"`
	Obfs         string   `json:"obfs"`
	ObfsHost     string   `json:"obfs_host"`
	UDP          bool     `json:"udp"`
	QUIC         bool     `json:"quic"`
	TFO          bool     `json:"tfo"`
	IPv6         bool     `json:"ipv6"`
	DNS          []string `json:"dns"`
	Enabled      bool     `json:"enabled"`
	PullInterval int      `json:"pull_interval"`
	PushInterval int      `json:"push_interval"`
}

// PanelUser is one authorized user (id + psk) from /api/node/users.
type PanelUser struct {
	ID  int    `json:"id"`
	PSK string `json:"psk"`
}

func (c *PanelClient) nodeQuery() string {
	q := url.Values{}
	q.Set("node_id", strconv.Itoa(c.nodeID))
	q.Set("token", c.token)
	return q.Encode()
}

// GetConfig pulls node config. changed=false (cfg=nil) on a 304.
func (c *PanelClient) GetConfig(ctx context.Context) (cfg *NodeConfig, changed bool, err error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet,
		fmt.Sprintf("%s/api/node/config?%s", c.base, c.nodeQuery()), nil)
	if c.cfgEtag != "" {
		req.Header.Set("If-None-Match", c.cfgEtag)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotModified {
		return nil, false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, false, fmt.Errorf("config: status %d", resp.StatusCode)
	}
	var nc NodeConfig
	if err := json.NewDecoder(resp.Body).Decode(&nc); err != nil {
		return nil, false, err
	}
	c.cfgEtag = resp.Header.Get("ETag")
	return &nc, true, nil
}

// GetUsers pulls the active user list. changed=false (users=nil) on a 304.
func (c *PanelClient) GetUsers(ctx context.Context) (users []PanelUser, changed bool, err error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet,
		fmt.Sprintf("%s/api/node/users?%s", c.base, c.nodeQuery()), nil)
	if c.usersEtag != "" {
		req.Header.Set("If-None-Match", c.usersEtag)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotModified {
		return nil, false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, false, fmt.Errorf("users: status %d", resp.StatusCode)
	}
	var body struct {
		Users []PanelUser `json:"users"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, false, err
	}
	c.usersEtag = resp.Header.Get("ETag")
	return body.Users, true, nil
}

// ReportTraffic posts cumulative deltas to /api/node/traffic.
func (c *PanelClient) ReportTraffic(ctx context.Context, t []UserTraffic) error {
	if len(t) == 0 {
		return nil
	}
	return c.post(ctx, "/api/node/traffic", t)
}

// Heartbeat posts the online {user_id: ip_count} map to /api/node/heartbeat.
func (c *PanelClient) Heartbeat(ctx context.Context, online map[int]int) error {
	return c.post(ctx, "/api/node/heartbeat", map[string]any{"online": online})
}

func (c *PanelClient) post(ctx context.Context, path string, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost,
		fmt.Sprintf("%s%s?%s", c.base, path, c.nodeQuery()), bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s: status %d", path, resp.StatusCode)
	}
	return nil
}
