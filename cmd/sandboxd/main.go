// Command sandboxd is the SnapCage control plane: an HTTP service that runs
// agent commands in disposable containers against reversible SQLite state.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	goruntime "runtime"
	"syscall"
	"time"

	"snapcage/internal/api"
	"snapcage/internal/runtime"
	"snapcage/internal/session"
	"snapcage/internal/snapshot"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "sandboxd:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := session.DefaultConfig()
	var (
		addr     = flag.String("addr", env("SANDBOXD_ADDR", ":8080"), "listen address")
		dataDir  = flag.String("data-dir", env("SANDBOXD_DATA_DIR", "./data"), "directory for session DBs, snapshots and metadata")
		hostData = flag.String("host-data-dir", env("SANDBOXD_HOST_DATA_DIR", ""), "data dir as seen by the Docker daemon (set when sandboxd runs in a container)")
		user     = flag.String("container-user", env("SANDBOXD_CONTAINER_USER", defaultUser()), "uid:gid for sandbox processes")
	)
	flag.StringVar(&cfg.Image, "image", env("SANDBOXD_IMAGE", cfg.Image), "sandbox container image")
	flag.DurationVar(&cfg.Defaults.Timeout, "timeout", cfg.Defaults.Timeout, "default per-command timeout")
	flag.Float64Var(&cfg.Defaults.CPUs, "cpus", cfg.Defaults.CPUs, "default CPU quota per sandbox")
	memMB := flag.Int64("memory-mb", cfg.Defaults.MemoryBytes>>20, "default memory cap per sandbox (MiB)")
	flag.Parse()
	cfg.Defaults.MemoryBytes = *memMB << 20
	cfg.HostDataDir = *hostData
	cfg.ContainerUser = *user

	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	store, err := snapshot.Open(*dataDir)
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer store.Close()

	docker, err := runtime.NewDocker()
	if err != nil {
		return err
	}
	defer docker.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	err = docker.Ping(pingCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("docker daemon unreachable: %w", err)
	}
	log.Info("ensuring sandbox image", "image", cfg.Image)
	if err := docker.EnsureImage(ctx, cfg.Image); err != nil {
		return err
	}

	mgr := session.NewManager(store, docker, cfg)
	srv := &http.Server{
		Addr:              *addr,
		Handler:           api.New(mgr, log),
		ReadHeaderTimeout: 10 * time.Second,
	}

	errC := make(chan error, 1)
	go func() {
		log.Info("sandboxd listening", "addr", *addr, "data_dir", store.DataDir())
		errC <- srv.ListenAndServe()
	}()

	select {
	case err := <-errC:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		log.Info("shutting down")
		shCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		return srv.Shutdown(shCtx)
	}
	return nil
}

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return def
}

// defaultUser runs sandboxes as the invoking user on Linux/macOS so they can
// write the bind-mounted workspace despite CapDrop=ALL. On Windows (Docker
// Desktop) uids do not apply to bind mounts, so the image default is used.
func defaultUser() string {
	if goruntime.GOOS == "windows" || os.Getuid() < 0 {
		return ""
	}
	return fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid())
}
