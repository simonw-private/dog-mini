package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"syscall"
	"time"
)

func (app *App) idleSuspendLoop() {
	timer := time.NewTimer(app.cfg.IdleSuspendAfter)
	defer timer.Stop()
	for {
		select {
		case <-app.ctx.Done():
			return
		case <-app.activityCh:
			resetTimer(timer, app.cfg.IdleSuspendAfter)
		case <-timer.C:
			app.tryIdleSuspend()
			resetTimer(timer, app.cfg.IdleSuspendAfter)
		}
	}
}

func resetTimer(timer *time.Timer, duration time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(duration)
}

func (app *App) resetIdleClock() {
	app.activityMu.Lock()
	app.lastActivity = time.Now()
	app.activityMu.Unlock()
	select {
	case app.activityCh <- struct{}{}:
	default:
	}
}

func (app *App) idleEligible() bool {
	app.activityMu.Lock()
	idleFor := time.Since(app.lastActivity)
	app.activityMu.Unlock()
	if idleFor < app.cfg.IdleSuspendAfter {
		return false
	}
	app.mu.RLock()
	running := app.state == "running" && app.child != nil && !app.shutting
	app.mu.RUnlock()
	if !running || app.lifecyclePending.Load() > 0 {
		return false
	}
	inFlight, held, _ := app.proxy.Counts()
	return inFlight == 0 && held == 0
}

func (app *App) tryIdleSuspend() {
	if !app.lifecycleMu.TryLock() {
		app.resetIdleClock()
		return
	}
	defer app.lifecycleMu.Unlock()

	if !app.idleEligible() {
		app.resetIdleClock()
		return
	}
	lockFile, acquired, err := tryActivityLock(app.cfg.ActivityLock)
	if err != nil {
		app.log("suspend_activity_lock_error", "error", err)
		app.resetIdleClock()
		return
	}
	if !acquired {
		app.log("suspend_skipped_activity_lock")
		app.resetIdleClock()
		return
	}
	defer releaseActivityLock(lockFile)

	requestCtx, cancel := context.WithTimeout(app.ctx, app.cfg.HoldTimeout)
	hold := app.proxy.AcquireHold()
	if hold == 0 {
		cancel()
		return
	}
	app.activityMu.Lock()
	app.suspendCancel = cancel
	app.activityMu.Unlock()
	defer func() {
		cancel()
		app.activityMu.Lock()
		app.suspendCancel = nil
		app.lastActivity = time.Now()
		app.activityMu.Unlock()
		app.proxy.ReleaseHold(hold)
		select {
		case app.activityCh <- struct{}{}:
		default:
		}
	}()

	if !app.idleEligible() || requestCtx.Err() != nil {
		return
	}
	app.mu.Lock()
	suspendChild := app.child
	app.state = "suspending"
	app.mu.Unlock()
	defer func() {
		app.mu.Lock()
		if app.state == "suspending" && app.child == suspendChild && !app.shutting {
			app.state = "running"
		}
		app.mu.Unlock()
	}()

	app.log("suspend_starting", "app", app.cfg.FlyAppName, "machine", app.cfg.FlyMachineID)
	err = callFlySuspend(requestCtx, app.cfg.FlyAPISocket, app.cfg.FlyAppName, app.cfg.FlyMachineID)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			app.log("suspend_canceled")
		} else {
			app.log("suspend_failed", "error", err)
		}
		return
	}
	app.mu.Lock()
	app.suspendCount++
	if app.state == "suspending" && app.child == suspendChild && !app.shutting {
		app.state = "running"
	}
	app.mu.Unlock()
	app.log("suspend_returned")
}

func tryActivityLock(path string) (*os.File, bool, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, false, fmt.Errorf("open activity lock: %w", err)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		file.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("flock activity lock: %w", err)
	}
	return file, true, nil
}

func releaseActivityLock(file *os.File) {
	if file == nil {
		return
	}
	_ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
	_ = file.Close()
}

func callFlySuspend(ctx context.Context, socket, appName, machineID string) error {
	transport := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socket)
		},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	path := fmt.Sprintf(
		"http://flaps/v1/apps/%s/machines/%s/suspend",
		url.PathEscape(appName),
		url.PathEscape(machineID),
	)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, path, nil)
	if err != nil {
		return fmt.Errorf("build Fly suspend request: %w", err)
	}
	response, err := client.Do(request)
	if err != nil {
		return fmt.Errorf("call Fly suspend API: %w", err)
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, response.Body)
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("Fly suspend API returned %s", response.Status)
	}
	return nil
}
