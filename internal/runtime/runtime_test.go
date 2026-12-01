package runtime_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Ashutosh258/SnapCage/internal/runtime"
	"github.com/Ashutosh258/SnapCage/internal/testutil"
)

const img = "python:3.12-alpine"

func TestDefaultLimitsAreSane(t *testing.T) {
	l := runtime.DefaultLimits()
	if l.MemoryBytes != 256<<20 || l.Timeout <= 0 || l.CPUs <= 0 || l.PidsLimit <= 0 {
		t.Fatalf("bad defaults: %+v", l)
	}
}

func TestResultStatus(t *testing.T) {
	cases := map[string]runtime.Result{
		"ok":           {},
		"nonzero_exit": {ExitCode: 2},
		"timeout":      {TimedOut: true, ExitCode: 137},
		"oom":          {OOMKilled: true, ExitCode: 137},
	}
	for want, r := range cases {
		if got := r.Status(); got != want {
			t.Errorf("%+v: got %s want %s", r, got, want)
		}
	}
}

func TestCreateAndRunCapturesOutputAndExitCode(t *testing.T) {
	d := testutil.Docker(t, img)
	res, err := d.CreateAndRun(context.Background(), runtime.Spec{
		Image: img,
		Cmd:   []string{"python", "-c", "import sys; print('hello'); print('oops', file=sys.stderr); sys.exit(3)"},
	}, runtime.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	if res.ExitCode != 3 || strings.TrimSpace(res.Stdout) != "hello" || strings.TrimSpace(res.Stderr) != "oops" {
		t.Fatalf("unexpected result: %+v", res)
	}
	if res.TimedOut || res.OOMKilled || res.Status() != "nonzero_exit" {
		t.Fatalf("unexpected flags: %+v", res)
	}
}

func TestSleepIsKilledByTimeout(t *testing.T) {
	d := testutil.Docker(t, img)
	limits := runtime.DefaultLimits()
	limits.Timeout = 2 * time.Second

	start := time.Now()
	res, err := d.CreateAndRun(context.Background(), runtime.Spec{Image: img, Cmd: []string{"sleep", "30"}}, limits)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if !res.TimedOut || res.Status() != "timeout" {
		t.Fatalf("expected timeout, got %+v", res)
	}
	if res.ExitCode == 0 {
		t.Fatalf("killed container reported exit 0: %+v", res)
	}
	if elapsed > 15*time.Second {
		t.Fatalf("timeout not enforced: took %s", elapsed)
	}
	if res.DurationMS < 1900 || res.DurationMS > 10000 {
		t.Fatalf("duration_ms out of range: %d", res.DurationMS)
	}
}

func TestNoOutboundNetwork(t *testing.T) {
	d := testutil.Docker(t, img)
	res, err := d.CreateAndRun(context.Background(), runtime.Spec{
		Image: img,
		Cmd: []string{"python", "-c",
			"import socket; socket.create_connection(('1.1.1.1', 53), timeout=3); print('CONNECTED')"},
	}, runtime.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	if res.ExitCode == 0 || strings.Contains(res.Stdout, "CONNECTED") {
		t.Fatalf("sandbox reached the network: %+v", res)
	}
}

func TestMemoryCapTriggersOOM(t *testing.T) {
	d := testutil.Docker(t, img)
	limits := runtime.DefaultLimits()
	limits.MemoryBytes = 32 << 20
	res, err := d.CreateAndRun(context.Background(), runtime.Spec{
		Image: img,
		// Multiplying a bytes object writes every page, unlike a lazily
		// zeroed bytearray, so the cgroup limit is actually hit.
		Cmd: []string{"python", "-c", "b = b'x' * (256 << 20); print(len(b))"},
	}, limits)
	if err != nil {
		t.Fatal(err)
	}
	if !res.OOMKilled || res.Status() != "oom" {
		t.Fatalf("expected OOM kill, got %+v", res)
	}
}

func TestOutputIsCapped(t *testing.T) {
	d := testutil.Docker(t, img)
	limits := runtime.DefaultLimits()
	limits.MaxOutput = 1024
	res, err := d.CreateAndRun(context.Background(), runtime.Spec{
		Image: img,
		Cmd:   []string{"python", "-c", "print('y' * 100000)"},
	}, limits)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Stdout) != 1024 || !res.StdoutTruncated {
		t.Fatalf("stdout len=%d truncated=%v", len(res.Stdout), res.StdoutTruncated)
	}
}

func TestRootFilesystemIsReadOnly(t *testing.T) {
	d := testutil.Docker(t, img)
	res, err := d.CreateAndRun(context.Background(), runtime.Spec{
		Image: img,
		Cmd:   []string{"sh", "-c", "touch /etc/pwned"},
	}, runtime.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	if res.ExitCode == 0 {
		t.Fatalf("wrote to root filesystem: %+v", res)
	}
}
