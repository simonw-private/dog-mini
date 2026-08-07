package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseOptionsUsesEnvironmentDefaultsAndFixesOneChildCommand(t *testing.T) {
	environment := map[string]string{
		"DOG_MINI_LISTEN":             "127.0.0.1:8123",
		"DOG_MINI_ADMIN_SOCKET":       "/tmp/from-env.sock",
		"DOG_MINI_HOLD_TIMEOUT":       "11s",
		"DOG_MINI_STARTUP_TIMEOUT":    "12s",
		"DOG_MINI_DRAIN_TIMEOUT":      "13s",
		"DOG_MINI_STOP_TIMEOUT":       "14s",
		"DOG_MINI_IDLE_SUSPEND_AFTER": "10m",
		"DOG_MINI_FLY_API_SOCKET":     "/tmp/fly-api.sock",
		"DOG_MINI_ACTIVITY_LOCK":      "/data/runtime-upgrade.lock",
		"FLY_APP_NAME":                "tenant-app",
		"FLY_MACHINE_ID":              "machine-id",
	}
	getenv := func(key string) string { return environment[key] }

	cfg, err := parseOptions([]string{
		"-drain-timeout", "17s",
		"--",
		"/data/runtime/launcher",
		"serve",
		"--immutable-argument",
	}, getenv)
	if err != nil {
		t.Fatalf("parseOptions: %v", err)
	}
	if cfg.Listen != "127.0.0.1:8123" || cfg.AdminSocket != "/tmp/from-env.sock" {
		t.Fatalf("string environment defaults not applied: %+v", cfg)
	}
	if cfg.HoldTimeout != 11*time.Second || cfg.StartupTimeout != 12*time.Second || cfg.DrainTimeout != 17*time.Second || cfg.StopTimeout != 14*time.Second {
		t.Fatalf("duration flags/environment not applied: %+v", cfg)
	}
	if cfg.IdleSuspendAfter != 10*time.Minute || cfg.FlyAPISocket != "/tmp/fly-api.sock" || cfg.ActivityLock != "/data/runtime-upgrade.lock" {
		t.Fatalf("suspend options not applied: %+v", cfg)
	}
	if cfg.FlyAppName != "tenant-app" || cfg.FlyMachineID != "machine-id" {
		t.Fatalf("Fly identity not applied: %+v", cfg)
	}
	if cfg.Command != "/data/runtime/launcher" || strings.Join(cfg.Args, "|") != "serve|--immutable-argument" {
		t.Fatalf("fixed child command parsed incorrectly: command=%q args=%v", cfg.Command, cfg.Args)
	}
}

func TestParseOptionsAllowsZeroToDisableSuspend(t *testing.T) {
	getenv := func(key string) string {
		switch key {
		case "DOG_MINI_ADMIN_SOCKET":
			return "/tmp/dog-mini.sock"
		case "DOG_MINI_IDLE_SUSPEND_AFTER":
			return "0"
		default:
			return ""
		}
	}
	cfg, err := parseOptions([]string{"--", "launcher"}, getenv)
	if err != nil {
		t.Fatalf("parseOptions: %v", err)
	}
	if cfg.IdleSuspendAfter != 0 {
		t.Fatalf("idle suspend = %s, want disabled", cfg.IdleSuspendAfter)
	}
}

func TestParseOptionsRejectsMissingCommandAndInvalidDuration(t *testing.T) {
	getenv := func(key string) string {
		if key == "DOG_MINI_ADMIN_SOCKET" {
			return "/tmp/dog-mini.sock"
		}
		return ""
	}
	if _, err := parseOptions(nil, getenv); err == nil || !strings.Contains(err.Error(), "child command") {
		t.Fatalf("missing command error = %v", err)
	}
	if _, err := parseOptions([]string{"-hold-timeout", "tomorrow", "--", "launcher"}, getenv); err == nil || !strings.Contains(err.Error(), "invalid value") {
		t.Fatalf("invalid duration error = %v", err)
	}
}

func TestRunReturnsErrorWhenUnexpectedExitRecoveryFails(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "crash-then-fail")
	t.Setenv("DOG_MINI_HELPER_CHILD", "1")
	t.Setenv("DOG_MINI_HELPER_CRASH_THEN_FAIL_FILE", marker)
	cfg, client := runFailureTestConfig(t)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, cfg) }()
	waitForAdminState(t, client, "running", time.Second)

	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "recovery failed") {
			t.Fatalf("run error = %v, want recovery failure", err)
		}
	case <-time.After(2 * time.Second):
		cancel()
		err := <-done
		t.Fatalf("run did not exit for terminal recovery failure; after cancel returned %v", err)
	}
	cancel()
}

func TestRunReturnsErrorWhenRollbackCannotRestartPreviousRelease(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "current-once")
	t.Setenv("DOG_MINI_HELPER_CHILD", "1")
	t.Setenv("DOG_MINI_HELPER_CURRENT_ONCE_FILE", marker)
	cfg, client := runFailureTestConfig(t)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, cfg) }()
	waitForAdminState(t, client, "running", time.Second)

	response, err := client.Post(
		"http://dog-mini/v1/switch",
		"application/json",
		strings.NewReader(fmt.Sprintf(`{"release":%q}`, unhealthyRelease)),
	)
	if err != nil {
		cancel()
		<-done
		t.Fatalf("POST terminal switch: %v", err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusInternalServerError {
		cancel()
		<-done
		t.Fatalf("terminal switch status = %d, want 500", response.StatusCode)
	}

	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "rollback failed") {
			t.Fatalf("run error = %v, want rollback failure", err)
		}
	case <-time.After(2 * time.Second):
		cancel()
		err := <-done
		t.Fatalf("run did not exit for terminal rollback failure; after cancel returned %v", err)
	}
	cancel()
}

func runFailureTestConfig(t *testing.T) (Config, *http.Client) {
	t.Helper()
	adminSocket := filepath.Join(os.TempDir(), fmt.Sprintf("dog-mini-run-%d-%d.sock", os.Getpid(), testSocketCounter.Add(1)))
	t.Cleanup(func() { _ = os.Remove(adminSocket) })
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", adminSocket)
		},
	}
	client := &http.Client{Transport: transport, Timeout: 3 * time.Second}
	t.Cleanup(transport.CloseIdleConnections)
	return Config{
		Listen:         "127.0.0.1:0",
		AdminSocket:    adminSocket,
		Command:        os.Args[0],
		Args:           []string{"-test.run=TestHelperChild", "--"},
		HoldTimeout:    time.Second,
		StartupTimeout: 150 * time.Millisecond,
		DrainTimeout:   150 * time.Millisecond,
		StopTimeout:    100 * time.Millisecond,
		Logger:         slog.New(slog.NewJSONHandler(io.Discard, nil)),
	}, client
}

func waitForAdminState(t *testing.T, client *http.Client, state string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last statusResponse
	for time.Now().Before(deadline) {
		response, err := client.Get("http://dog-mini/v1/status")
		if err == nil {
			if decodeErr := json.NewDecoder(response.Body).Decode(&last); decodeErr == nil && last.State == state {
				response.Body.Close()
				return
			}
			response.Body.Close()
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("admin state did not become %q; last=%+v", state, last)
}
