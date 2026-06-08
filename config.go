package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
)

// Config is the agent's static configuration: where the panel is and which
// node we are. Everything else (port, obfs, users…) is pulled from the
// panel at runtime. Written by install.sh to /etc/kiru/config.json.
type Config struct {
	APIHost string `json:"api_host"`
	NodeID  int    `json:"node_id"`
	Token   string `json:"token"`
}

// LoadConfig reads flags, optionally a JSON config file, and env vars.
// Precedence: explicit flags > config file > env (KIRU_*).
func LoadConfig() (*Config, error) {
	var (
		configPath = flag.String("c", "", "path to JSON config file")
		apiHost    = flag.String("api-host", "", "panel base URL, e.g. https://panel.example.com")
		nodeID     = flag.Int("node-id", 0, "node id assigned by the panel")
		token      = flag.String("token", "", "per-node token from the panel")
	)
	flag.Parse()

	cfg := &Config{
		APIHost: os.Getenv("KIRU_API_HOST"),
		Token:   os.Getenv("KIRU_TOKEN"),
	}
	if v := os.Getenv("KIRU_NODE_ID"); v != "" {
		fmt.Sscanf(v, "%d", &cfg.NodeID)
	}

	if *configPath != "" {
		b, err := os.ReadFile(*configPath)
		if err != nil {
			return nil, fmt.Errorf("read config: %w", err)
		}
		if err := json.Unmarshal(b, cfg); err != nil {
			return nil, fmt.Errorf("parse config: %w", err)
		}
	}

	if *apiHost != "" {
		cfg.APIHost = *apiHost
	}
	if *nodeID != 0 {
		cfg.NodeID = *nodeID
	}
	if *token != "" {
		cfg.Token = *token
	}

	cfg.APIHost = strings.TrimRight(cfg.APIHost, "/")
	if cfg.APIHost == "" || cfg.NodeID == 0 || cfg.Token == "" {
		return nil, fmt.Errorf("api-host, node-id and token are all required")
	}
	return cfg, nil
}
