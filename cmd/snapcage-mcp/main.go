// Command snapcage-mcp is a Model Context Protocol server (stdio transport)
// that lets AI agents use a running sandboxd through a policy gate.
//
// Example client config (Claude Code / Claude Desktop):
//
//	{"mcpServers": {"snapcage": {
//	    "command": "snapcage-mcp",
//	    "env": {"SNAPCAGE_API_URL": "http://localhost:8080", "MAX_EXECS_PER_SESSION": "20"}}}}
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/Ashutosh258/SnapCage/internal/mcp"
)

func main() {
	// stdout carries the protocol; all diagnostics go to stderr.
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))

	maxExecs := mcp.DefaultMaxExecs
	if v := os.Getenv("MAX_EXECS_PER_SESSION"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			fmt.Fprintf(os.Stderr, "snapcage-mcp: MAX_EXECS_PER_SESSION must be a positive integer, got %q\n", v)
			os.Exit(2)
		}
		maxExecs = n
	}
	apiURL := os.Getenv("SNAPCAGE_API_URL")
	if apiURL == "" {
		apiURL = mcp.DefaultAPIURL
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := mcp.NewServer(mcp.Config{APIURL: apiURL, MaxExecsPerSession: maxExecs, Logger: log})
	log.Info("snapcage-mcp ready", "api", apiURL, "max_execs_per_session", maxExecs)
	if err := srv.Serve(ctx, os.Stdin, os.Stdout); err != nil && ctx.Err() == nil {
		log.Error("serve failed", "err", err)
		os.Exit(1)
	}
}
