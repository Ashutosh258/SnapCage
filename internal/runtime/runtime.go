// Package runtime runs untrusted commands inside disposable, resource-capped
// Docker containers with no network access.
package runtime

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	goruntime "runtime"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/image"
	"github.com/docker/docker/api/types/mount"
	"github.com/docker/docker/client"
	"github.com/docker/docker/errdefs"
	"github.com/docker/docker/pkg/stdcopy"
)

// Limits are the hard resource caps applied to every sandbox container.
type Limits struct {
	CPUs        float64       // fractional CPUs, e.g. 0.5 (enforced via CFS quota)
	MemoryBytes int64         // hard memory cap; swap is disabled (MemorySwap == Memory)
	PidsLimit   int64         // max processes inside the container (fork-bomb guard)
	Timeout     time.Duration // wall-clock limit; the container is SIGKILLed when exceeded
	MaxOutput   int64         // per-stream cap on captured stdout/stderr bytes
}

// DefaultLimits returns conservative caps suitable for short agent commands.
func DefaultLimits() Limits {
	return Limits{
		CPUs:        0.5,
		MemoryBytes: 256 << 20,
		PidsLimit:   64,
		Timeout:     10 * time.Second,
		MaxOutput:   1 << 20,
	}
}

// HostUser returns "uid:gid" of the current process on Unix, so sandboxes can
// write a bind-mounted workspace owned by that user despite CapDrop=ALL. On
// Windows (Docker Desktop) uids do not apply to bind mounts, so it returns ""
// and the image default is used.
func HostUser() string {
	if goruntime.GOOS == "windows" || os.Getuid() < 0 {
		return ""
	}
	return fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid())
}

// Mount is a host directory exposed inside the sandbox.
type Mount struct {
	HostPath      string // absolute path as seen by the Docker daemon
	ContainerPath string
	ReadOnly      bool
}

// Spec describes one sandboxed command.
type Spec struct {
	Image   string
	Cmd     []string
	Env     []string
	WorkDir string
	User    string // "uid:gid"; empty keeps the image default
	Mounts  []Mount
}

// Result is the structured, JSON-serialisable outcome of a run.
type Result struct {
	ContainerID     string `json:"container_id"`
	ExitCode        int    `json:"exit_code"`
	Stdout          string `json:"stdout"`
	Stderr          string `json:"stderr"`
	StdoutTruncated bool   `json:"stdout_truncated,omitempty"`
	StderrTruncated bool   `json:"stderr_truncated,omitempty"`
	DurationMS      int64  `json:"duration_ms"`
	TimedOut        bool   `json:"timed_out"`
	OOMKilled       bool   `json:"oom_killed"`
}

// Status collapses a Result into one audit-friendly word.
func (r Result) Status() string {
	switch {
	case r.TimedOut:
		return "timeout"
	case r.OOMKilled:
		return "oom"
	case r.ExitCode != 0:
		return "nonzero_exit"
	default:
		return "ok"
	}
}

// Runner is the interface the rest of the system depends on, so tests can
// substitute a fake without a Docker daemon.
type Runner interface {
	CreateAndRun(ctx context.Context, spec Spec, limits Limits) (Result, error)
}

// Docker is a Runner backed by the Docker Engine API.
type Docker struct {
	cli *client.Client
}

// NewDocker connects using the standard DOCKER_HOST / DOCKER_* environment.
func NewDocker() (*Docker, error) {
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return nil, fmt.Errorf("docker client: %w", err)
	}
	return &Docker{cli: cli}, nil
}

// Ping verifies the daemon is reachable.
func (d *Docker) Ping(ctx context.Context) error {
	_, err := d.cli.Ping(ctx)
	return err
}

// Close releases the underlying HTTP transport.
func (d *Docker) Close() error { return d.cli.Close() }

// EnsureImage pulls img if it is not already present locally. Pulling happens
// on the host daemon, so it is unaffected by the sandbox's NetworkMode.
func (d *Docker) EnsureImage(ctx context.Context, img string) error {
	if _, err := d.cli.ImageInspect(ctx, img); err == nil {
		return nil
	} else if !errdefs.IsNotFound(err) {
		return fmt.Errorf("inspect image %s: %w", img, err)
	}
	rc, err := d.cli.ImagePull(ctx, img, image.PullOptions{})
	if err != nil {
		return fmt.Errorf("pull image %s: %w", img, err)
	}
	defer rc.Close()
	_, err = io.Copy(io.Discard, rc) // the pull completes only once the stream is drained
	return err
}

// CreateAndRun creates a locked-down container, runs it to completion or until
// limits.Timeout elapses, collects its output, and always removes it.
//
// A non-nil error means the sandbox itself could not be driven (daemon down,
// bad image, ...). A command that fails, times out, or is OOM-killed is NOT an
// error: it is reported in Result.
func (d *Docker) CreateAndRun(ctx context.Context, spec Spec, limits Limits) (Result, error) {
	if len(spec.Cmd) == 0 {
		return Result{}, errors.New("runtime: empty command")
	}
	if limits.Timeout <= 0 {
		return Result{}, errors.New("runtime: timeout must be positive")
	}
	if limits.MaxOutput <= 0 {
		limits.MaxOutput = DefaultLimits().MaxOutput
	}

	cfg := &container.Config{
		Image:           spec.Image,
		Cmd:             spec.Cmd,
		Env:             spec.Env,
		WorkingDir:      spec.WorkDir,
		User:            spec.User,
		NetworkDisabled: true,
		AttachStdout:    false,
		AttachStderr:    false,
		Tty:             false,
	}

	mounts := make([]mount.Mount, 0, len(spec.Mounts))
	for _, m := range spec.Mounts {
		mounts = append(mounts, mount.Mount{
			Type:     mount.TypeBind,
			Source:   m.HostPath,
			Target:   m.ContainerPath,
			ReadOnly: m.ReadOnly,
		})
	}

	pids := limits.PidsLimit
	host := &container.HostConfig{
		NetworkMode:    "none",
		Mounts:         mounts,
		ReadonlyRootfs: true,
		// Writable scratch space that never touches the host disk.
		Tmpfs:       map[string]string{"/tmp": "rw,noexec,nosuid,size=16m"},
		CapDrop:     []string{"ALL"},
		SecurityOpt: []string{"no-new-privileges"},
		Resources: container.Resources{
			NanoCPUs:   int64(limits.CPUs * 1e9),
			Memory:     limits.MemoryBytes,
			MemorySwap: limits.MemoryBytes, // equal to Memory => no swap
			PidsLimit:  &pids,
		},
	}

	// Container lifecycle calls use a context detached from the run deadline:
	// when the command times out we still need to kill, inspect and remove.
	ctl := context.WithoutCancel(ctx)

	created, err := d.cli.ContainerCreate(ctl, cfg, host, nil, nil, "")
	if err != nil {
		return Result{}, fmt.Errorf("create container: %w", err)
	}
	res := Result{ContainerID: created.ID}
	defer func() {
		rmCtx, cancel := context.WithTimeout(ctl, 30*time.Second)
		defer cancel()
		_ = d.cli.ContainerRemove(rmCtx, created.ID, container.RemoveOptions{Force: true})
	}()

	runCtx, cancel := context.WithTimeout(ctx, limits.Timeout)
	defer cancel()

	start := time.Now()
	if err := d.cli.ContainerStart(ctl, created.ID, container.StartOptions{}); err != nil {
		return res, fmt.Errorf("start container: %w", err)
	}

	waitC, errC := d.cli.ContainerWait(runCtx, created.ID, container.WaitConditionNotRunning)
	select {
	case w := <-waitC:
		res.DurationMS = time.Since(start).Milliseconds()
		if w.Error != nil {
			return res, fmt.Errorf("wait container: %s", w.Error.Message)
		}
		res.ExitCode = int(w.StatusCode)
	case err := <-errC:
		res.DurationMS = time.Since(start).Milliseconds()
		if runCtx.Err() == nil {
			return res, fmt.Errorf("wait container: %w", err)
		}
		// Deadline hit (or caller cancelled): hard-kill and wait for it to stop.
		res.TimedOut = errors.Is(runCtx.Err(), context.DeadlineExceeded)
		if err := d.cli.ContainerKill(ctl, created.ID, "KILL"); err != nil && !errdefs.IsConflict(err) && !errdefs.IsNotFound(err) {
			return res, fmt.Errorf("kill container: %w", err)
		}
		stopCtx, stopCancel := context.WithTimeout(ctl, 15*time.Second)
		defer stopCancel()
		wc, ec := d.cli.ContainerWait(stopCtx, created.ID, container.WaitConditionNotRunning)
		select {
		case w := <-wc:
			res.ExitCode = int(w.StatusCode)
		case err := <-ec:
			return res, fmt.Errorf("wait killed container: %w", err)
		}
		if !res.TimedOut {
			return res, ctx.Err()
		}
	}

	if info, err := d.cli.ContainerInspect(ctl, created.ID); err == nil && info.State != nil {
		res.OOMKilled = info.State.OOMKilled
	}

	if err := d.collectLogs(ctl, created.ID, limits.MaxOutput, &res); err != nil {
		return res, err
	}
	return res, nil
}

func (d *Docker) collectLogs(ctx context.Context, id string, max int64, res *Result) error {
	rc, err := d.cli.ContainerLogs(ctx, id, container.LogsOptions{ShowStdout: true, ShowStderr: true})
	if err != nil {
		return fmt.Errorf("container logs: %w", err)
	}
	defer rc.Close()
	stdout := &capWriter{max: max}
	stderr := &capWriter{max: max}
	if _, err := stdcopy.StdCopy(stdout, stderr, rc); err != nil {
		return fmt.Errorf("demux logs: %w", err)
	}
	res.Stdout, res.StdoutTruncated = stdout.buf.String(), stdout.truncated
	res.Stderr, res.StderrTruncated = stderr.buf.String(), stderr.truncated
	return nil
}

// capWriter keeps the first max bytes and silently discards the rest, so a
// chatty sandbox cannot exhaust control-plane memory.
type capWriter struct {
	buf       bytes.Buffer
	max       int64
	truncated bool
}

func (w *capWriter) Write(p []byte) (int, error) {
	room := w.max - int64(w.buf.Len())
	if room <= 0 {
		w.truncated = w.truncated || len(p) > 0
		return len(p), nil
	}
	if int64(len(p)) > room {
		w.buf.Write(p[:room])
		w.truncated = true
		return len(p), nil
	}
	return w.buf.Write(p)
}
