package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const unhealthyRelease = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"

var testSocketCounter atomic.Uint64

type childResponse struct {
	PID               int    `json:"pid"`
	ProcessGroupID    int    `json:"process_group_id"`
	GrandchildPID     int    `json:"grandchild_pid,omitempty"`
	GrandchildGroupID int    `json:"grandchild_group_id,omitempty"`
	Release           string `json:"release"`
	OverridePresent   bool   `json:"override_present"`
}

type statusResponse struct {
	State         string `json:"state"`
	Release       string `json:"release"`
	PID           int    `json:"pid"`
	ChildPort     int    `json:"child_port"`
	InFlight      int    `json:"in_flight"`
	HeldRequests  int    `json:"held_requests"`
	RequestsTotal int64  `json:"requests_total"`
	SuspendCount  int64  `json:"suspend_count"`
	LastError     string `json:"last_error,omitempty"`
	Ready         bool   `json:"ready"`
}

// TestHelperChild is re-executed as the fixed supervised command. Its
// behavior is controlled only by inherited test-only environment variables
// and DATASETTE_RUNTIME_RELEASE, which lets the integration tests exercise
// cold start, readiness failure, drain, and crash recovery deterministically.
func TestHelperChild(t *testing.T) {
	if os.Getenv("DOG_MINI_HELPER_CHILD") != "1" {
		return
	}
	if startedPath := os.Getenv("DOG_MINI_HELPER_STARTED_FILE"); startedPath != "" {
		if err := os.WriteFile(startedPath, []byte("started"), 0600); err != nil {
			os.Exit(98)
		}
	}
	if os.Getenv("DOG_MINI_HELPER_STUBBORN_PROCESS") == "1" {
		signal.Ignore(syscall.SIGTERM)
		if readyPath := os.Getenv("DOG_MINI_HELPER_STUBBORN_READY"); readyPath != "" {
			if err := os.WriteFile(readyPath, []byte("ready"), 0600); err != nil {
				os.Exit(97)
			}
		}
		for {
			time.Sleep(time.Hour)
		}
	}

	port := os.Getenv("PORT")
	if port == "" {
		os.Exit(91)
	}
	release, overridePresent := os.LookupEnv("DATASETTE_RUNTIME_RELEASE")
	if !overridePresent {
		release = "current"
	}
	currentOncePath := os.Getenv("DOG_MINI_HELPER_CURRENT_ONCE_FILE")
	crashThenFailPath := os.Getenv("DOG_MINI_HELPER_CRASH_THEN_FAIL_FILE")
	currentUnavailable := false
	for _, marker := range []string{currentOncePath, crashThenFailPath} {
		if release == "current" && marker != "" {
			if _, err := os.Stat(marker); err == nil {
				currentUnavailable = true
			}
		}
	}

	delayKey := "DOG_MINI_HELPER_DELAY_" + strings.ToUpper(release)
	if release != "current" && release != "image" {
		delayKey = "DOG_MINI_HELPER_DELAY_DIGEST"
	}
	if raw := os.Getenv(delayKey); raw != "" {
		delay, err := time.ParseDuration(raw)
		if err != nil {
			os.Exit(92)
		}
		time.Sleep(delay)
	}
	grandchildPID := 0
	grandchildGroupID := 0
	if os.Getenv("DOG_MINI_HELPER_GRANDCHILD") == "1" {
		grandchild := exec.Command("sleep", "60")
		if err := grandchild.Start(); err != nil {
			os.Exit(95)
		}
		grandchildPID = grandchild.Process.Pid
		grandchildGroupID, _ = syscall.Getpgid(grandchildPID)
		go func() { _ = grandchild.Wait() }()
	}
	if release == "current" && os.Getenv("DOG_MINI_HELPER_STUBBORN_GRANDCHILD") == "1" {
		terminate := make(chan os.Signal, 1)
		signal.Notify(terminate, syscall.SIGTERM)
		go func() {
			<-terminate
			os.Exit(0)
		}()
		grandchild := exec.Command(os.Args[0], "-test.run=TestHelperChild", "--")
		grandchild.Env = append(os.Environ(), "DOG_MINI_HELPER_STUBBORN_PROCESS=1")
		grandchild.Stdout = os.Stdout
		grandchild.Stderr = os.Stderr
		if err := grandchild.Start(); err != nil {
			os.Exit(96)
		}
		grandchildPID = grandchild.Process.Pid
		grandchildGroupID, _ = syscall.Getpgid(grandchildPID)
		go func() { _ = grandchild.Wait() }()
	}

	mux := http.NewServeMux()
	var firstReadiness sync.Once
	mux.HandleFunc("/-/launched", func(w http.ResponseWriter, _ *http.Request) {
		if release == unhealthyRelease || currentUnavailable {
			http.Error(w, "candidate intentionally unhealthy", http.StatusServiceUnavailable)
			return
		}
		firstReadiness.Do(func() {
			if release != "current" {
				return
			}
			if currentOncePath != "" {
				_ = os.WriteFile(currentOncePath, []byte("used"), 0600)
			}
			if crashThenFailPath != "" {
				_ = os.WriteFile(crashThenFailPath, []byte("used"), 0600)
				go func() {
					time.Sleep(30 * time.Millisecond)
					os.Exit(24)
				}()
			}
		})
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/crash", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
		go func() {
			time.Sleep(20 * time.Millisecond)
			os.Exit(23)
		}()
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			delay, err := time.ParseDuration(r.URL.Query().Get("wait"))
			if err != nil {
				http.Error(w, "bad delay", http.StatusBadRequest)
				return
			}
			time.Sleep(delay)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(childResponse{
			PID:               os.Getpid(),
			ProcessGroupID:    mustProcessGroupID(),
			GrandchildPID:     grandchildPID,
			GrandchildGroupID: grandchildGroupID,
			Release:           release,
			OverridePresent:   overridePresent,
		})
	})

	server := &http.Server{Handler: mux}
	listener, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", port))
	if err != nil {
		os.Exit(93)
	}
	if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
		os.Exit(94)
	}
	os.Exit(0)
}

func mustProcessGroupID() int {
	groupID, err := syscall.Getpgid(os.Getpid())
	if err != nil {
		return -1
	}
	return groupID
}

type testApp struct {
	app         *App
	publicURL   string
	adminClient *http.Client
	adminURL    string
}

func startTestApp(t *testing.T, mutate func(*Config)) *testApp {
	t.Helper()

	t.Setenv("DOG_MINI_HELPER_CHILD", "1")
	adminSocket := filepath.Join(
		os.TempDir(),
		fmt.Sprintf("dog-mini-%d-%d.sock", os.Getpid(), testSocketCounter.Add(1)),
	)
	t.Cleanup(func() { _ = os.Remove(adminSocket) })
	cfg := Config{
		Listen:         "127.0.0.1:0",
		AdminSocket:    adminSocket,
		Command:        os.Args[0],
		Args:           []string{"-test.run=TestHelperChild", "--"},
		HoldTimeout:    3 * time.Second,
		StartupTimeout: 750 * time.Millisecond,
		DrainTimeout:   2 * time.Second,
		StopTimeout:    500 * time.Millisecond,
		Logger:         slog.New(slog.NewJSONHandler(io.Discard, nil)),
	}
	if mutate != nil {
		mutate(&cfg)
	}

	app, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := app.Start(ctx); err != nil {
		cancel()
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer shutdownCancel()
		_ = app.Shutdown(shutdownCtx)
	})

	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", cfg.AdminSocket)
		},
	}
	return &testApp{
		app:         app,
		publicURL:   "http://" + app.PublicAddr(),
		adminClient: &http.Client{Transport: transport, Timeout: 5 * time.Second},
		adminURL:    "http://dog-mini",
	}
}

func (ta *testApp) status(t *testing.T) statusResponse {
	t.Helper()
	resp, err := ta.adminClient.Get(ta.adminURL + "/v1/status")
	if err != nil {
		t.Fatalf("GET status: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("GET status returned %d: %s", resp.StatusCode, body)
	}
	var status statusResponse
	if err := json.NewDecoder(resp.Body).Decode(&status); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	return status
}

func (ta *testApp) doSwitch(body string) (int, map[string]any, error) {
	resp, err := ta.adminClient.Post(
		ta.adminURL+"/v1/switch",
		"application/json",
		strings.NewReader(body),
	)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	result := make(map[string]any)
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return 0, nil, err
	}
	return resp.StatusCode, result, nil
}

func (ta *testApp) switchRelease(t *testing.T, body string) (int, map[string]any) {
	t.Helper()
	status, result, err := ta.doSwitch(body)
	if err != nil {
		t.Fatalf("POST switch: %v", err)
	}
	return status, result
}

func waitForStatus(t *testing.T, ta *testApp, timeout time.Duration, condition func(statusResponse) bool) statusResponse {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last statusResponse
	for time.Now().Before(deadline) {
		last = ta.status(t)
		if condition(last) {
			return last
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("status condition not met after %s; last status: %+v", timeout, last)
	return statusResponse{}
}

func getChild(t *testing.T, client *http.Client, url string) childResponse {
	t.Helper()
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("GET %s returned %d: %s", url, resp.StatusCode, body)
	}
	var child childResponse
	if err := json.NewDecoder(resp.Body).Decode(&child); err != nil {
		t.Fatalf("decode child response: %v", err)
	}
	return child
}

func TestColdStartHoldsRequestsAndOmitsCurrentReleaseOverride(t *testing.T) {
	t.Setenv("DATASETTE_RUNTIME_RELEASE", "must-not-leak")
	t.Setenv("DOG_MINI_HELPER_DELAY_CURRENT", "200ms")
	ta := startTestApp(t, nil)

	readyResp, err := http.Get(ta.publicURL + "/_dog-mini/ready")
	if err != nil {
		t.Fatalf("GET public readiness: %v", err)
	}
	readyResp.Body.Close()
	if readyResp.StatusCode != http.StatusOK {
		t.Fatalf("readiness during hold = %d, want 200", readyResp.StatusCode)
	}

	started := time.Now()
	child := getChild(t, &http.Client{Timeout: 3 * time.Second}, ta.publicURL+"/")
	if elapsed := time.Since(started); elapsed < 150*time.Millisecond {
		t.Fatalf("cold-start request was not held: returned after %s", elapsed)
	}
	if child.Release != "current" {
		t.Fatalf("initial release = %q, want current", child.Release)
	}
	if child.OverridePresent {
		t.Fatal("DATASETTE_RUNTIME_RELEASE must be omitted for the current sentinel")
	}

	status := waitForStatus(t, ta, time.Second, func(s statusResponse) bool {
		return s.State == "running"
	})
	if status.Release != "current" || status.PID != child.PID || status.ChildPort == 0 || !status.Ready {
		t.Fatalf("unexpected running status: %+v", status)
	}
}

func TestStartWithCanceledContextDoesNotLaunchChildOrOpenListeners(t *testing.T) {
	t.Setenv("DOG_MINI_HELPER_CHILD", "1")
	startedFile := filepath.Join(t.TempDir(), "child-started")
	t.Setenv("DOG_MINI_HELPER_STARTED_FILE", startedFile)
	adminSocket := filepath.Join(os.TempDir(), fmt.Sprintf("dog-mini-canceled-%d-%d.sock", os.Getpid(), testSocketCounter.Add(1)))
	t.Cleanup(func() { _ = os.Remove(adminSocket) })

	app, err := New(Config{
		Listen:         "127.0.0.1:0",
		AdminSocket:    adminSocket,
		Command:        os.Args[0],
		Args:           []string{"-test.run=TestHelperChild", "--"},
		HoldTimeout:    time.Second,
		StartupTimeout: time.Second,
		DrainTimeout:   100 * time.Millisecond,
		StopTimeout:    100 * time.Millisecond,
		Logger:         slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = app.Start(ctx)
	if err == nil {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), time.Second)
		_ = app.Shutdown(shutdownCtx)
		shutdownCancel()
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want context.Canceled", err)
	}
	time.Sleep(75 * time.Millisecond)
	if _, err := os.Stat(startedFile); !os.IsNotExist(err) {
		t.Fatalf("child launched for canceled context: %v", err)
	}
	if app.PublicAddr() != "" {
		t.Fatalf("public listener opened at %q for canceled context", app.PublicAddr())
	}
	if _, err := os.Lstat(adminSocket); !os.IsNotExist(err) {
		t.Fatalf("admin socket created for canceled context: %v", err)
	}
}

func TestAdminSocketReplacesStaleSocketUses0600AndCleansUpOnShutdown(t *testing.T) {
	adminSocket := filepath.Join(
		os.TempDir(),
		fmt.Sprintf("dog-mini-stale-%d-%d.sock", os.Getpid(), testSocketCounter.Add(1)),
	)
	t.Cleanup(func() { _ = os.Remove(adminSocket) })

	stale, err := net.Listen("unix", adminSocket)
	if err != nil {
		t.Fatalf("create stale admin socket: %v", err)
	}
	stale.(*net.UnixListener).SetUnlinkOnClose(false)
	if err := stale.Close(); err != nil {
		t.Fatalf("close stale admin socket: %v", err)
	}

	ta := startTestApp(t, func(cfg *Config) {
		cfg.AdminSocket = adminSocket
	})
	waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "running" })

	info, err := os.Lstat(adminSocket)
	if err != nil {
		t.Fatalf("stat live admin socket: %v", err)
	}
	if info.Mode()&os.ModeSocket == 0 {
		t.Fatalf("admin path mode = %s, want Unix socket", info.Mode())
	}
	if got := info.Mode().Perm(); got != 0600 {
		t.Fatalf("admin socket permissions = %#o, want 0600", got)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := ta.app.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if _, err := os.Lstat(adminSocket); !os.IsNotExist(err) {
		t.Fatalf("admin socket remains after shutdown: %v", err)
	}
}

func TestAdminSwitchAcceptsOnlyStrictReleaseJSON(t *testing.T) {
	ta := startTestApp(t, nil)
	waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "running" })

	invalid := []string{
		`{}`,
		`{"release":"current"}`,
		`{"release":"IMAGE"}`,
		`{"release":"abc"}`,
		`{"release":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}`,
		`{"release":"image","command":"sh"}`,
		`{"release":"image"} {"release":"image"}`,
		`[]`,
	}
	for _, body := range invalid {
		body := body
		t.Run(strconv.Quote(body), func(t *testing.T) {
			status, result := ta.switchRelease(t, body)
			if status != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; response=%v", status, result)
			}
			if result["error"] == "" {
				t.Fatalf("missing error response: %v", result)
			}
		})
	}

	request, err := http.NewRequest(http.MethodGet, ta.adminURL+"/v1/switch", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := ta.adminClient.Do(request)
	if err != nil {
		t.Fatalf("GET switch: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET switch status = %d, want 405", resp.StatusCode)
	}
}

func TestSwitchDrainsOldChildAndHoldsNewRequestsUntilCandidateReady(t *testing.T) {
	t.Setenv("DOG_MINI_HELPER_DELAY_IMAGE", "175ms")
	ta := startTestApp(t, nil)
	waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "running" })
	client := &http.Client{Timeout: 4 * time.Second}

	type childResult struct {
		child childResponse
		err   error
	}
	slowDone := make(chan childResult, 1)
	go func() {
		resp, err := client.Get(ta.publicURL + "/slow?wait=250ms")
		if err != nil {
			slowDone <- childResult{err: err}
			return
		}
		defer resp.Body.Close()
		var child childResponse
		err = json.NewDecoder(resp.Body).Decode(&child)
		slowDone <- childResult{child: child, err: err}
	}()
	waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.InFlight == 1 })

	type switchResult struct {
		status int
		body   map[string]any
		err    error
	}
	switchDone := make(chan switchResult, 1)
	go func() {
		status, body, err := ta.doSwitch(`{"release":"image"}`)
		switchDone <- switchResult{status: status, body: body, err: err}
	}()
	waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "switching" })

	heldStarted := time.Now()
	heldDone := make(chan childResult, 1)
	go func() {
		resp, err := client.Get(ta.publicURL + "/")
		if err != nil {
			heldDone <- childResult{err: err}
			return
		}
		defer resp.Body.Close()
		var child childResponse
		err = json.NewDecoder(resp.Body).Decode(&child)
		heldDone <- childResult{child: child, err: err}
	}()
	waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.HeldRequests == 1 })

	slow := <-slowDone
	if slow.err != nil {
		t.Fatalf("slow old request failed during drain: %v", slow.err)
	}
	if slow.child.Release != "current" {
		t.Fatalf("slow request release = %q, want current", slow.child.Release)
	}

	switched := <-switchDone
	if switched.err != nil {
		t.Fatalf("switch request failed: %v", switched.err)
	}
	if switched.status != http.StatusOK || switched.body["release"] != "image" {
		t.Fatalf("switch response status=%d body=%v", switched.status, switched.body)
	}

	held := <-heldDone
	if held.err != nil {
		t.Fatalf("held request failed: %v", held.err)
	}
	if held.child.Release != "image" || !held.child.OverridePresent {
		t.Fatalf("held request reached wrong child: %+v", held.child)
	}
	if elapsed := time.Since(heldStarted); elapsed < 300*time.Millisecond {
		t.Fatalf("request was released before drain and candidate readiness: %s", elapsed)
	}
	if held.child.PID == slow.child.PID {
		t.Fatal("switch did not replace the child process")
	}

	status := ta.status(t)
	if status.State != "running" || status.Release != "image" || status.PID != held.child.PID {
		t.Fatalf("unexpected status after switch: %+v", status)
	}
}

func TestFailedSwitchRestartsPreviousReleaseBeforeReleasingHeldRequests(t *testing.T) {
	ta := startTestApp(t, func(cfg *Config) {
		cfg.StartupTimeout = 175 * time.Millisecond
	})
	initial := waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "running" })

	type switchResult struct {
		status int
		body   map[string]any
		err    error
	}
	switchDone := make(chan switchResult, 1)
	go func() {
		status, body, err := ta.doSwitch(fmt.Sprintf(`{"release":%q}`, unhealthyRelease))
		switchDone <- switchResult{status: status, body: body, err: err}
	}()
	waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "switching" })

	type requestResult struct {
		child childResponse
		err   error
	}
	heldDone := make(chan requestResult, 1)
	go func() {
		resp, err := (&http.Client{Timeout: 3 * time.Second}).Get(ta.publicURL + "/")
		if err != nil {
			heldDone <- requestResult{err: err}
			return
		}
		defer resp.Body.Close()
		var child childResponse
		err = json.NewDecoder(resp.Body).Decode(&child)
		heldDone <- requestResult{child: child, err: err}
	}()
	waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.HeldRequests == 1 })

	switched := <-switchDone
	if switched.err != nil {
		t.Fatalf("switch request failed: %v", switched.err)
	}
	if switched.status != http.StatusInternalServerError {
		t.Fatalf("failed switch status=%d body=%v, want 500", switched.status, switched.body)
	}
	if ok, present := switched.body["ok"].(bool); !present || ok {
		t.Fatalf("failed switch ok = %#v, want explicit false", switched.body["ok"])
	}
	if active, present := switched.body["candidate_active"].(bool); !present || active {
		t.Fatalf("failed switch candidate_active = %#v, want explicit false after rollback", switched.body["candidate_active"])
	}
	errorMessage, _ := switched.body["error"].(string)
	if !strings.Contains(errorMessage, "candidate") || strings.Contains(errorMessage, "rollback failed") {
		t.Fatalf("unexpected failed-switch error: %q", errorMessage)
	}

	held := <-heldDone
	if held.err != nil {
		t.Fatalf("held request failed after rollback: %v", held.err)
	}
	if held.child.Release != "current" || held.child.OverridePresent {
		t.Fatalf("held request did not reach restored current release: %+v", held.child)
	}
	if held.child.PID == initial.PID {
		t.Fatal("rollback must start and verify a fresh previous child")
	}

	status := ta.status(t)
	if status.State != "running" || status.Release != "current" || status.PID != held.child.PID {
		t.Fatalf("unexpected status after rollback: %+v", status)
	}
}

func TestStrictSwitchBodyRejectsTrailingNonWhitespace(t *testing.T) {
	// Unit-level coverage keeps the strict decoder requirement obvious even
	// if the HTTP handler changes its error formatting.
	for _, body := range []string{
		`{"release":"image"}null`,
		`{"release":"image"}\ntrue`,
	} {
		var request switchRequest
		err := decodeSwitchRequest(bytes.NewBufferString(body), &request)
		if err == nil {
			t.Fatalf("decodeSwitchRequest(%q) unexpectedly succeeded", body)
		}
	}
}
