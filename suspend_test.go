package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

type fakeFlyAPI struct {
	socket    string
	requests  chan fakeFlyRequest
	canceled  chan struct{}
	completed atomic.Int64
	release   chan struct{}
	server    *http.Server
}

type fakeFlyRequest struct {
	path string
	host string
}

func startFakeFlyAPI(t *testing.T, block bool) *fakeFlyAPI {
	t.Helper()
	socket := filepath.Join(
		os.TempDir(),
		fmt.Sprintf("dog-mini-fly-%d-%d.sock", os.Getpid(), testSocketCounter.Add(1)),
	)
	_ = os.Remove(socket)
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatalf("listen on fake Fly socket: %v", err)
	}
	fake := &fakeFlyAPI{
		socket:   socket,
		requests: make(chan fakeFlyRequest, 4),
		canceled: make(chan struct{}, 4),
		release:  make(chan struct{}),
	}
	fake.server = &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fake.requests <- fakeFlyRequest{path: r.URL.Path, host: r.Host}
		if block {
			select {
			case <-r.Context().Done():
				fake.canceled <- struct{}{}
				return
			case <-fake.release:
			}
		}
		fake.completed.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})}
	go func() { _ = fake.server.Serve(listener) }()
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = fake.server.Shutdown(shutdownCtx)
		_ = os.Remove(socket)
	})
	return fake
}

func TestIdleSuspendHonorsActivityFlockAndRequestCancelsInProgressCall(t *testing.T) {
	fake := startFakeFlyAPI(t, true)
	activityLock := filepath.Join(t.TempDir(), "runtime-upgrade.lock")
	lockFile, err := os.OpenFile(activityLock, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatalf("open activity lock: %v", err)
	}
	defer lockFile.Close()
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("acquire activity lock: %v", err)
	}

	ta := startTestApp(t, func(cfg *Config) {
		cfg.IdleSuspendAfter = 100 * time.Millisecond
		cfg.FlyAPISocket = fake.socket
		cfg.ActivityLock = activityLock
		cfg.FlyAppName = "test-app"
		cfg.FlyMachineID = "machine-123"
	})
	initial := waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "running" })

	select {
	case request := <-fake.requests:
		t.Fatalf("suspend called while runtime activity lock was held: %s", request.path)
	case <-time.After(250 * time.Millisecond):
	}
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatalf("release activity lock: %v", err)
	}

	select {
	case request := <-fake.requests:
		want := "/v1/apps/test-app/machines/machine-123/suspend"
		if request.path != want || request.host != "flaps" {
			t.Fatalf("suspend request = host %q path %q, want host flaps path %q", request.host, request.path, want)
		}
	case <-time.After(time.Second):
		t.Fatal("idle app did not call the local Fly suspend API after activity lock release")
	}

	child := getChild(t, &http.Client{Timeout: 2 * time.Second}, ta.publicURL+"/")
	if child.PID != initial.PID {
		t.Fatalf("request during suspend reached PID %d, want still-live PID %d", child.PID, initial.PID)
	}
	select {
	case <-fake.canceled:
	case <-time.After(time.Second):
		t.Fatal("incoming request did not cancel the in-progress suspend call")
	}
	if fake.completed.Load() != 0 {
		t.Fatalf("canceled suspend completed %d times", fake.completed.Load())
	}
	if status := ta.status(t); status.SuspendCount != 0 || status.PID != initial.PID {
		t.Fatalf("unexpected status after canceled suspend: %+v", status)
	}
}

func TestSuccessfulIdleSuspendKeepsChildAliveAndResetsIdle(t *testing.T) {
	fake := startFakeFlyAPI(t, false)
	activityLock := filepath.Join(t.TempDir(), "runtime-upgrade.lock")
	ta := startTestApp(t, func(cfg *Config) {
		cfg.IdleSuspendAfter = 125 * time.Millisecond
		cfg.FlyAPISocket = fake.socket
		cfg.ActivityLock = activityLock
		cfg.FlyAppName = "test-app"
		cfg.FlyMachineID = "machine-123"
	})
	initial := waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "running" })

	select {
	case request := <-fake.requests:
		want := "/v1/apps/test-app/machines/machine-123/suspend"
		if request.path != want || request.host != "flaps" {
			t.Fatalf("suspend request = host %q path %q, want host flaps path %q", request.host, request.path, want)
		}
	case <-time.After(time.Second):
		t.Fatal("idle app did not call the local Fly suspend API")
	}
	status := waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.SuspendCount == 1 })
	if status.PID != initial.PID || status.Release != "current" || status.State != "running" {
		t.Fatalf("successful suspend changed live child: before=%+v after=%+v", initial, status)
	}
	child := getChild(t, &http.Client{Timeout: time.Second}, ta.publicURL+"/")
	if child.PID != initial.PID {
		t.Fatalf("post-suspend request reached PID %d, want %d", child.PID, initial.PID)
	}
}

func TestChildDeathDuringSuspendKeepsRequestHeldUntilRecoveryReady(t *testing.T) {
	t.Setenv("DOG_MINI_HELPER_DELAY_CURRENT", "125ms")
	fake := startFakeFlyAPI(t, true)
	activityLock := filepath.Join(t.TempDir(), "runtime-upgrade.lock")
	ta := startTestApp(t, func(cfg *Config) {
		cfg.IdleSuspendAfter = 100 * time.Millisecond
		cfg.FlyAPISocket = fake.socket
		cfg.ActivityLock = activityLock
		cfg.FlyAppName = "test-app"
		cfg.FlyMachineID = "machine-123"
	})
	initial := waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "running" })
	select {
	case <-fake.requests:
	case <-time.After(time.Second):
		t.Fatal("idle app did not begin suspend call")
	}
	ta.app.mu.RLock()
	trackedChild := ta.app.child
	ta.app.mu.RUnlock()
	if trackedChild == nil || trackedChild.pid != initial.PID {
		t.Fatalf("tracked child does not match status: status=%+v child=%v", initial, trackedChild)
	}
	if err := trackedChild.cmd.Process.Kill(); err != nil {
		t.Fatalf("kill child during suspend: %v", err)
	}
	select {
	case <-trackedChild.done:
	case <-time.After(300 * time.Millisecond):
		t.Fatalf("killed child did not exit; kill(0)=%v", syscall.Kill(initial.PID, 0))
	}
	select {
	case <-fake.canceled:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("unexpected child death did not cancel in-progress suspend")
	}

	type responseResult struct {
		status int
		child  childResponse
		err    error
	}
	started := time.Now()
	done := make(chan responseResult, 1)
	go func() {
		response, err := (&http.Client{Timeout: 2 * time.Second}).Get(ta.publicURL + "/")
		if err != nil {
			done <- responseResult{err: err}
			return
		}
		defer response.Body.Close()
		result := responseResult{status: response.StatusCode}
		if response.StatusCode == http.StatusOK {
			result.err = json.NewDecoder(response.Body).Decode(&result.child)
		}
		done <- result
	}()

	select {
	case result := <-done:
		if result.err != nil || result.status != http.StatusOK {
			t.Fatalf("request escaped recovery hold: %+v", result)
		}
		if result.child.PID == initial.PID || result.child.Release != "current" {
			t.Fatalf("request did not reach recovered child: before=%+v after=%+v", initial, result.child)
		}
		if elapsed := time.Since(started); elapsed < 80*time.Millisecond {
			t.Fatalf("request was not held for recovery readiness: %s", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("request did not complete after recovery")
	}
}
