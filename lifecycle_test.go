package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestTransitionStopContextLeavesInitReapMargin(t *testing.T) {
	app := &App{cfg: Config{StopTimeout: 50 * time.Millisecond}}
	started := time.Now()
	ctx, cancel := app.transitionStopContext()
	defer cancel()

	deadline, ok := ctx.Deadline()
	if !ok {
		t.Fatal("transition stop context has no deadline")
	}
	if margin := deadline.Sub(started) - app.cfg.StopTimeout; margin < 2*time.Second {
		t.Fatalf("post-SIGKILL reap margin = %s, want at least 2s", margin)
	}
}

func TestUnexpectedChildExitRestartsSameActiveReleaseAndHoldsRequests(t *testing.T) {
	t.Setenv("DOG_MINI_HELPER_DELAY_CURRENT", "125ms")
	ta := startTestApp(t, nil)
	initial := waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "running" })

	response, err := http.Get(ta.publicURL + "/crash")
	if err != nil {
		t.Fatalf("trigger crash: %v", err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Fatalf("crash endpoint status = %d, want 204", response.StatusCode)
	}
	waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "recovering" })

	started := time.Now()
	child := getChild(t, &http.Client{Timeout: 2 * time.Second}, ta.publicURL+"/")
	if elapsed := time.Since(started); elapsed < 80*time.Millisecond {
		t.Fatalf("request during recovery was not held: %s", elapsed)
	}
	if child.PID == initial.PID {
		t.Fatal("unexpected exit did not replace child process")
	}
	if child.Release != "current" || child.OverridePresent {
		t.Fatalf("recovery changed active release: %+v", child)
	}
	status := ta.status(t)
	if status.State != "running" || status.Release != "current" || status.PID != child.PID {
		t.Fatalf("unexpected recovery status: %+v", status)
	}
}

func TestUnexpectedExitStopsRemainingProcessGroupBeforeRecovery(t *testing.T) {
	t.Setenv("DOG_MINI_HELPER_STUBBORN_GRANDCHILD", "1")
	stubbornReady := t.TempDir() + "/ready"
	t.Setenv("DOG_MINI_HELPER_STUBBORN_READY", stubbornReady)
	ta := startTestApp(t, func(cfg *Config) {
		cfg.StopTimeout = 100 * time.Millisecond
	})
	initial := getChild(t, &http.Client{Timeout: time.Second}, ta.publicURL+"/")
	if initial.GrandchildPID == 0 || initial.GrandchildGroupID != initial.PID {
		t.Fatalf("helper did not start descendant in child's process group: %+v", initial)
	}
	t.Cleanup(func() { _ = syscall.Kill(initial.GrandchildPID, syscall.SIGKILL) })
	deadline := time.Now().Add(time.Second)
	for {
		if _, err := os.Stat(stubbornReady); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("stubborn grandchild did not become ready")
		}
		time.Sleep(10 * time.Millisecond)
	}

	response, err := http.Get(ta.publicURL + "/crash")
	if err != nil {
		t.Fatalf("trigger crash: %v", err)
	}
	response.Body.Close()
	recovered := waitForStatus(t, ta, 2*time.Second, func(s statusResponse) bool {
		return s.State == "running" && s.PID != 0 && s.PID != initial.PID
	})
	waitForProcessGone(t, initial.GrandchildPID, 500*time.Millisecond)
	if recovered.Release != "current" {
		t.Fatalf("recovery changed release: %+v", recovered)
	}
}

func TestUnexpectedExitCleanupErrorIsTerminalWithoutRecovery(t *testing.T) {
	ta := startTestApp(t, nil)
	initial := waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "running" })
	realStop := ta.app.stopChildFn
	ta.app.stopChildFn = func(ctx context.Context, child *childProcess, timeout time.Duration) error {
		if child.pid != initial.PID {
			return realStop(ctx, child, timeout)
		}
		if err := realStop(ctx, child, timeout); err != nil {
			return err
		}
		return errors.New("injected unexpected-exit PGID ambiguity")
	}
	t.Cleanup(func() { ta.app.stopChildFn = realStop })

	response, err := http.Get(ta.publicURL + "/crash")
	if err != nil {
		t.Fatalf("trigger crash: %v", err)
	}
	response.Body.Close()
	failed := waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "failed" })
	if failed.PID != initial.PID || failed.Release != "current" {
		t.Fatalf("terminal cleanup failure did not retain exited child identity: before=%+v after=%+v", initial, failed)
	}
	time.Sleep(100 * time.Millisecond)
	if later := ta.status(t); later.State != "failed" || later.PID != initial.PID {
		t.Fatalf("recovery launched after ambiguous old-PGID cleanup: %+v", later)
	}
}

func TestConcurrentSwitchesSerializeInArrivalOrder(t *testing.T) {
	t.Setenv("DOG_MINI_HELPER_DELAY_IMAGE", "125ms")
	t.Setenv("DOG_MINI_HELPER_DELAY_DIGEST", "125ms")
	ta := startTestApp(t, nil)
	waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "running" })
	digest := strings.Repeat("a", 64)

	type result struct {
		status int
		body   map[string]any
		err    error
	}
	firstDone := make(chan result, 1)
	go func() {
		status, body, err := ta.doSwitch(`{"release":"image"}`)
		firstDone <- result{status: status, body: body, err: err}
	}()
	waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "switching" })

	secondDone := make(chan result, 1)
	go func() {
		status, body, err := ta.doSwitch(`{"release":"` + digest + `"}`)
		secondDone <- result{status: status, body: body, err: err}
	}()

	first := <-firstDone
	if first.err != nil || first.status != http.StatusOK || first.body["release"] != "image" {
		t.Fatalf("first switch: status=%d body=%v err=%v", first.status, first.body, first.err)
	}
	second := <-secondDone
	if second.err != nil || second.status != http.StatusOK || second.body["release"] != digest {
		t.Fatalf("second switch: status=%d body=%v err=%v", second.status, second.body, second.err)
	}
	child := getChild(t, &http.Client{Timeout: time.Second}, ta.publicURL+"/")
	if child.Release != digest {
		t.Fatalf("final child release = %q, want second release %q", child.Release, digest)
	}
}

func TestSwitchStopFailureIsTerminalEvenAfterDirectChildExited(t *testing.T) {
	ta := startTestApp(t, nil)
	initial := waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "running" })

	realStop := ta.app.stopChildFn
	ta.app.stopChildFn = func(ctx context.Context, child *childProcess, timeout time.Duration) error {
		if err := realStop(ctx, child, timeout); err != nil {
			return err
		}
		return errors.New("injected ambiguous full-PGID stop result")
	}
	t.Cleanup(func() { ta.app.stopChildFn = realStop })

	code, body := ta.switchRelease(t, `{"release":"image"}`)
	if code != http.StatusInternalServerError {
		t.Fatalf("switch status = %d, body=%v, want 500", code, body)
	}
	if active, present := body["candidate_active"].(bool); !present || active {
		t.Fatalf("candidate_active = %#v, want false", body["candidate_active"])
	}
	status := ta.status(t)
	if status.State != "failed" || status.Release != "current" || status.PID != initial.PID {
		t.Fatalf("ambiguous stop was not terminal: before=%+v after=%+v", initial, status)
	}
	waitForProcessGone(t, initial.PID, time.Second)
	time.Sleep(75 * time.Millisecond)
	if later := ta.status(t); later.State != "failed" || later.PID != initial.PID {
		t.Fatalf("dog-mini launched another child after ambiguous stop: %+v", later)
	}
}

func TestCandidateCleanupFailureIsTerminalAndNeverRollsBack(t *testing.T) {
	ta := startTestApp(t, nil)
	initial := waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "running" })

	realStop := ta.app.stopChildFn
	ta.app.stopChildFn = func(ctx context.Context, child *childProcess, timeout time.Duration) error {
		if child.release == unhealthyRelease {
			return errors.New("injected candidate cleanup failure")
		}
		return realStop(ctx, child, timeout)
	}
	t.Cleanup(func() { ta.app.stopChildFn = realStop })

	code, body := ta.switchRelease(t, `{"release":"`+unhealthyRelease+`"}`)
	if code != http.StatusInternalServerError {
		t.Fatalf("switch status = %d, body=%v, want 500", code, body)
	}
	if ok, present := body["ok"].(bool); !present || ok {
		t.Fatalf("failed switch ok = %#v, want explicit false", body["ok"])
	}
	if active, present := body["candidate_active"].(bool); !present || !active {
		t.Fatalf("failed switch candidate_active = %#v, want true", body["candidate_active"])
	}
	failed := ta.status(t)
	if failed.State != "failed" || failed.Release != "current" || failed.PID == 0 || failed.PID == initial.PID {
		t.Fatalf("surviving candidate was not tracked safely: before=%+v after=%+v", initial, failed)
	}
	if err := syscall.Kill(failed.PID, 0); err != nil {
		t.Fatalf("candidate should still be alive after injected cleanup failure: %v", err)
	}
	time.Sleep(75 * time.Millisecond)
	if status := ta.status(t); status.State != "failed" || status.PID != failed.PID {
		t.Fatalf("rollback overlapped the surviving candidate: %+v", status)
	}

	ta.app.stopChildFn = realStop
	ta.app.mu.RLock()
	survivingCandidate := ta.app.child
	ta.app.mu.RUnlock()
	stopCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	if err := realStop(stopCtx, survivingCandidate, 100*time.Millisecond); err != nil {
		cancel()
		t.Fatalf("stop injected surviving candidate: %v", err)
	}
	cancel()
	time.Sleep(100 * time.Millisecond)
	if status := ta.status(t); status.State != "failed" || status.PID != failed.PID {
		t.Fatalf("candidate exit incorrectly triggered rollback after terminal cleanup failure: %+v", status)
	}
}

func TestCandidateCleanupErrorAfterLeaderExitNeverRollsBack(t *testing.T) {
	ta := startTestApp(t, nil)
	initial := waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "running" })

	realStop := ta.app.stopChildFn
	ta.app.stopChildFn = func(ctx context.Context, child *childProcess, timeout time.Duration) error {
		if child.release != unhealthyRelease {
			return realStop(ctx, child, timeout)
		}
		if err := realStop(ctx, child, timeout); err != nil {
			return err
		}
		return errors.New("injected cleanup ambiguity after leader exit")
	}
	t.Cleanup(func() { ta.app.stopChildFn = realStop })

	code, body := ta.switchRelease(t, `{"release":"`+unhealthyRelease+`"}`)
	if code != http.StatusInternalServerError {
		t.Fatalf("switch status = %d, body=%v, want 500", code, body)
	}
	if active, present := body["candidate_active"].(bool); !present || !active {
		t.Fatalf("candidate_active = %#v, want conservative true", body["candidate_active"])
	}
	failed := ta.status(t)
	if failed.State != "failed" || failed.Release != "current" || failed.PID == 0 || failed.PID == initial.PID {
		t.Fatalf("ambiguous stopped candidate was not retained as terminal state: before=%+v after=%+v", initial, failed)
	}
	waitForProcessGone(t, failed.PID, time.Second)
	time.Sleep(100 * time.Millisecond)
	if later := ta.status(t); later.State != "failed" || later.PID != failed.PID {
		t.Fatalf("rollback launched after non-nil cleanup result: %+v", later)
	}
}

func TestSwitchDrainTimeoutPreservesOldChildAndInflightRequest(t *testing.T) {
	ta := startTestApp(t, func(cfg *Config) {
		cfg.DrainTimeout = 75 * time.Millisecond
	})
	initial := waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "running" })

	type requestResult struct {
		child childResponse
		err   error
	}
	slowDone := make(chan requestResult, 1)
	go func() {
		resp, err := (&http.Client{Timeout: 2 * time.Second}).Get(ta.publicURL + "/slow?wait=250ms")
		if err != nil {
			slowDone <- requestResult{err: err}
			return
		}
		defer resp.Body.Close()
		var child childResponse
		err = json.NewDecoder(resp.Body).Decode(&child)
		slowDone <- requestResult{child: child, err: err}
	}()
	waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.InFlight == 1 })

	code, body := ta.switchRelease(t, `{"release":"image"}`)
	if code != http.StatusInternalServerError {
		t.Fatalf("switch status = %d, body=%v, want 500", code, body)
	}
	if !strings.Contains(fmt.Sprint(body["error"]), "drain") {
		t.Fatalf("switch error does not describe drain timeout: %v", body)
	}
	status := ta.status(t)
	if status.State != "running" || status.Release != "current" || status.PID != initial.PID {
		t.Fatalf("drain timeout did not preserve old child: before=%+v after=%+v", initial, status)
	}
	slow := <-slowDone
	if slow.err != nil || slow.child.PID != initial.PID || slow.child.Release != "current" {
		t.Fatalf("in-flight request was not preserved: result=%+v", slow)
	}
	child := getChild(t, &http.Client{Timeout: time.Second}, ta.publicURL+"/")
	if child.PID != initial.PID || child.Release != "current" {
		t.Fatalf("traffic did not resume on old child after drain abort: %+v", child)
	}
}

func TestSwitchStopsEntireOldProcessGroupBeforeStartingCandidate(t *testing.T) {
	t.Setenv("DOG_MINI_HELPER_STUBBORN_GRANDCHILD", "1")
	stubbornReady := t.TempDir() + "/ready"
	t.Setenv("DOG_MINI_HELPER_STUBBORN_READY", stubbornReady)
	ta := startTestApp(t, func(cfg *Config) {
		cfg.StopTimeout = 100 * time.Millisecond
	})
	initial := getChild(t, &http.Client{Timeout: time.Second}, ta.publicURL+"/")
	if initial.GrandchildPID == 0 {
		t.Fatal("helper child did not start stubborn grandchild")
	}
	if initial.ProcessGroupID != initial.PID || initial.GrandchildGroupID != initial.ProcessGroupID {
		t.Fatalf("helper process groups were not shared as expected: %+v", initial)
	}
	t.Cleanup(func() { _ = syscall.Kill(initial.GrandchildPID, syscall.SIGKILL) })
	deadline := time.Now().Add(time.Second)
	for {
		if _, err := os.Stat(stubbornReady); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("stubborn grandchild did not install its SIGTERM handler")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := syscall.Kill(initial.GrandchildPID, syscall.SIGTERM); err != nil {
		t.Fatalf("probe stubborn grandchild SIGTERM: %v", err)
	}
	time.Sleep(25 * time.Millisecond)
	if err := syscall.Kill(initial.GrandchildPID, 0); err != nil {
		t.Fatalf("grandchild did not ignore SIGTERM as required by test: %v", err)
	}

	code, body := ta.switchRelease(t, `{"release":"image"}`)
	if code != http.StatusOK {
		t.Fatalf("switch status = %d, body=%v, want 200", code, body)
	}
	waitForProcessGone(t, initial.PID, time.Second)
	waitForProcessGone(t, initial.GrandchildPID, time.Second)

	current := getChild(t, &http.Client{Timeout: time.Second}, ta.publicURL+"/")
	if current.Release != "image" || current.PID == initial.PID {
		t.Fatalf("candidate did not replace old child: before=%+v after=%+v", initial, current)
	}
}

func TestGracefulShutdownDrainsRequestAndStopsChildProcessGroup(t *testing.T) {
	t.Setenv("DOG_MINI_HELPER_GRANDCHILD", "1")
	ta := startTestApp(t, nil)
	waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "running" })
	initial := getChild(t, &http.Client{Timeout: time.Second}, ta.publicURL+"/")
	if initial.GrandchildPID == 0 {
		t.Fatal("helper child did not start grandchild")
	}

	type requestResult struct {
		child childResponse
		err   error
	}
	slowDone := make(chan requestResult, 1)
	go func() {
		resp, err := (&http.Client{Timeout: 2 * time.Second}).Get(ta.publicURL + "/slow?wait=175ms")
		if err != nil {
			slowDone <- requestResult{err: err}
			return
		}
		defer resp.Body.Close()
		var child childResponse
		err = json.NewDecoder(resp.Body).Decode(&child)
		slowDone <- requestResult{child: child, err: err}
	}()
	waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.InFlight == 1 })

	shutdownDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		shutdownDone <- ta.app.Shutdown(ctx)
	}()

	slow := <-slowDone
	if slow.err != nil {
		t.Fatalf("in-flight request failed during shutdown drain: %v", slow.err)
	}
	if slow.child.PID != initial.PID {
		t.Fatalf("drained request changed PID: before=%d response=%d", initial.PID, slow.child.PID)
	}
	if err := <-shutdownDone; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	waitForProcessGone(t, initial.PID, time.Second)
	waitForProcessGone(t, initial.GrandchildPID, time.Second)
	_, err := http.Get(ta.publicURL + "/_dog-mini/ready")
	if err == nil {
		t.Fatal("public listener still accepted requests after shutdown")
	}
}

func TestShutdownFailsHeldHandlersWithoutConsumingDeadline(t *testing.T) {
	ta := startTestApp(t, func(cfg *Config) {
		cfg.HoldTimeout = 5 * time.Second
		cfg.DrainTimeout = 200 * time.Millisecond
		cfg.StopTimeout = 100 * time.Millisecond
	})
	waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "running" })
	lease := ta.app.proxy.AcquireHold()
	defer ta.app.proxy.ReleaseHold(lease)

	type responseResult struct {
		status int
		err    error
	}
	requestDone := make(chan responseResult, 1)
	go func() {
		response, err := (&http.Client{Timeout: 2 * time.Second}).Get(ta.publicURL + "/")
		if err != nil {
			requestDone <- responseResult{err: err}
			return
		}
		response.Body.Close()
		requestDone <- responseResult{status: response.StatusCode}
	}()
	waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.HeldRequests == 1 })

	started := time.Now()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	err := ta.app.Shutdown(shutdownCtx)
	cancel()
	if err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if elapsed := time.Since(started); elapsed > 500*time.Millisecond {
		t.Fatalf("Shutdown consumed deadline on held handler: %s", elapsed)
	}
	select {
	case result := <-requestDone:
		if result.err != nil || result.status != http.StatusServiceUnavailable {
			t.Fatalf("held request result = %+v, want 503", result)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("held request was not explicitly failed during shutdown")
	}
}

func TestUnexpectedListenerFailureIsTerminalAndHoldsTraffic(t *testing.T) {
	for _, test := range []struct {
		name  string
		close func(*App) error
	}{
		{name: "public", close: func(app *App) error { return app.publicListener.Close() }},
		{name: "admin", close: func(app *App) error { return app.adminListener.Close() }},
	} {
		t.Run(test.name, func(t *testing.T) {
			ta := startTestApp(t, func(cfg *Config) {
				cfg.HoldTimeout = 150 * time.Millisecond
			})
			initial := waitForStatus(t, ta, time.Second, func(s statusResponse) bool { return s.State == "running" })
			if err := test.close(ta.app); err != nil {
				t.Fatalf("close %s listener: %v", test.name, err)
			}
			deadline := time.Now().Add(time.Second)
			for ta.app.Status().State != "failed" && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
			}
			failed := ta.app.Status()
			if failed.State != "failed" || failed.PID != initial.PID {
				t.Fatalf("listener loss was not terminal: before=%+v after=%+v", initial, failed)
			}
			if test.name == "admin" {
				response, err := (&http.Client{Timeout: time.Second}).Get(ta.publicURL + "/")
				if err != nil {
					t.Fatalf("GET traffic held after admin listener loss: %v", err)
				}
				response.Body.Close()
				if response.StatusCode != http.StatusServiceUnavailable {
					t.Fatalf("traffic status after terminal admin loss = %d, want 503", response.StatusCode)
				}
			}
		})
	}
}

func waitForProcessGone(t *testing.T, pid int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		err := syscall.Kill(pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("process %d still exists after %s", pid, timeout)
}
