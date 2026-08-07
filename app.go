package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type Status struct {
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

type App struct {
	cfg Config
	// stopChildFn is replaceable by tests so stop failures can be exercised
	// without relying on operating-system timing or permissions failures.
	stopChildFn func(context.Context, *childProcess, time.Duration) error

	proxy *holdingProxy

	lifecycleMu      sync.Mutex
	lifecyclePending atomic.Int64

	mu            sync.RWMutex
	state         string
	activeRelease string
	child         *childProcess
	lastError     string
	suspendCount  int64
	shutting      bool

	ctx    context.Context
	cancel context.CancelFunc

	publicListener net.Listener
	publicServer   *http.Server
	adminListener  net.Listener
	adminServer    *http.Server

	initialDone  chan struct{}
	initialErr   error
	shutdown     atomic.Bool
	terminalCh   chan error
	terminalOnce sync.Once

	activityMu    sync.Mutex
	lastActivity  time.Time
	activityCh    chan struct{}
	suspendCancel context.CancelFunc
}

func New(cfg Config) (*App, error) {
	cfg.applyDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	app := &App{
		cfg:           cfg,
		stopChildFn:   stopChild,
		state:         "starting",
		activeRelease: "current",
		initialDone:   make(chan struct{}),
		terminalCh:    make(chan error, 1),
		lastActivity:  time.Now(),
		activityCh:    make(chan struct{}, 1),
	}
	app.proxy = newHoldingProxy(cfg.HoldTimeout, app.recordActivity)
	return app, nil
}

func (app *App) Start(parent context.Context) error {
	if err := parent.Err(); err != nil {
		return err
	}
	if app.publicListener != nil {
		return fmt.Errorf("already started")
	}
	app.ctx, app.cancel = context.WithCancel(parent)

	publicListener, err := net.Listen("tcp", app.cfg.Listen)
	if err != nil {
		return fmt.Errorf("listen on public address: %w", err)
	}
	app.publicListener = publicListener
	app.publicServer = &http.Server{Handler: app.publicHandler()}

	adminListener, err := listenUnixSocket(app.cfg.AdminSocket)
	if err != nil {
		publicListener.Close()
		return err
	}
	app.adminListener = adminListener
	app.adminServer = &http.Server{Handler: app.adminHandler()}

	go func() {
		if err := app.publicServer.Serve(publicListener); err != nil {
			app.listenerFailed("public", err)
		}
	}()
	go func() {
		if err := app.adminServer.Serve(adminListener); err != nil {
			app.listenerFailed("admin", err)
		}
	}()

	app.log("started", "listen", publicListener.Addr().String(), "admin_socket", app.cfg.AdminSocket)
	go app.startInitialChild()
	if app.cfg.IdleSuspendAfter > 0 {
		go app.idleSuspendLoop()
	}
	return nil
}

func listenUnixSocket(path string) (net.Listener, error) {
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("admin socket path exists and is not a socket: %s", path)
		}
		if err := os.Remove(path); err != nil {
			return nil, fmt.Errorf("remove stale admin socket: %w", err)
		}
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("inspect admin socket: %w", err)
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		return nil, fmt.Errorf("listen on admin socket: %w", err)
	}
	if err := os.Chmod(path, 0600); err != nil {
		listener.Close()
		return nil, fmt.Errorf("secure admin socket: %w", err)
	}
	return listener, nil
}

func (app *App) PublicAddr() string {
	if app.publicListener == nil {
		return ""
	}
	return app.publicListener.Addr().String()
}

func (app *App) publicHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/_dog-mini/ready" {
			if r.Method != http.MethodGet {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			status := app.Status()
			code := http.StatusOK
			if !status.Ready {
				code = http.StatusServiceUnavailable
			}
			writeJSON(w, code, map[string]any{"ready": status.Ready, "state": status.State})
			return
		}
		app.proxy.ServeHTTP(w, r)
	})
}

func (app *App) Status() Status {
	app.mu.RLock()
	status := Status{
		State:        app.state,
		Release:      app.activeRelease,
		LastError:    app.lastError,
		SuspendCount: app.suspendCount,
		Ready:        app.state == "starting" || app.state == "running" || app.state == "switching" || app.state == "recovering" || app.state == "suspending",
	}
	if app.child != nil {
		status.PID = app.child.pid
		status.ChildPort = app.child.port
	}
	app.mu.RUnlock()
	status.InFlight, status.HeldRequests, status.RequestsTotal = app.proxy.Counts()
	return status
}

func (app *App) startInitialChild() {
	app.withLifecycle(func() {
		app.mu.RLock()
		shutting := app.shutting
		app.mu.RUnlock()
		if err := app.ctx.Err(); err != nil || shutting || app.shutdown.Load() {
			if err == nil {
				err = context.Canceled
			}
			app.initialErr = err
			close(app.initialDone)
			return
		}
		child, err := app.launch("current")
		if err != nil {
			app.failWithChild(fmt.Errorf("initial child failed: %w", err), child)
			app.initialErr = err
			close(app.initialDone)
			return
		}
		app.activate(child, "current", true, 0)
		close(app.initialDone)
	})
}

func (app *App) launch(release string) (*childProcess, error) {
	if err := app.ctx.Err(); err != nil {
		return nil, err
	}
	app.mu.RLock()
	shutting := app.shutting
	app.mu.RUnlock()
	if shutting {
		return nil, context.Canceled
	}
	app.log("child_starting", "release", release)
	child, err := startChild(app.cfg, release)
	if err != nil {
		return nil, err
	}
	readyCtx, cancel := context.WithTimeout(app.ctx, app.cfg.StartupTimeout)
	defer cancel()
	if err := waitForChildReady(readyCtx, child); err != nil {
		stopCtx, stopCancel := app.transitionStopContext()
		cleanupErr := app.stopChildFn(stopCtx, child, app.cfg.StopTimeout)
		stopCancel()
		if cleanupErr != nil {
			return child, errors.Join(err, fmt.Errorf("unready child cleanup was not confirmed: %w", cleanupErr))
		}
		return nil, err
	}
	app.log("child_ready", "release", release, "pid", child.pid, "port", child.port)
	return child, nil
}

func (app *App) activate(child *childProcess, release string, clearError bool, hold holdToken) {
	app.mu.Lock()
	app.child = child
	app.activeRelease = release
	app.state = "running"
	if clearError {
		app.lastError = ""
	}
	app.mu.Unlock()
	app.proxy.ActivateHold(hold, child.port)
	app.resetIdleClock()
	go app.monitorChild(child)
}

func (app *App) monitorChild(child *childProcess) {
	<-child.done
	hold := app.proxy.AcquireHold()
	app.mu.Lock()
	unexpected := app.child == child && !app.shutting && app.state != "failed"
	release := app.activeRelease
	if unexpected {
		app.state = "recovering"
	}
	app.mu.Unlock()
	if !unexpected {
		app.proxy.ReleaseHold(hold)
		return
	}
	// Child death is activity: cancel a suspend call before recovery waits on
	// lifecycleMu, otherwise the Machine could suspend with no serving child.
	app.recordActivity()
	app.log("child_exited", "release", release, "pid", child.pid, "error", child.waitError())
	go app.recoverChild(child, release, hold)
}

func (app *App) recoverChild(exited *childProcess, release string, hold holdToken) {
	app.withLifecycle(func() {
		app.mu.Lock()
		if app.child != exited || app.shutting {
			app.mu.Unlock()
			app.proxy.ReleaseHold(hold)
			return
		}
		app.state = "recovering"
		app.child = nil
		app.mu.Unlock()

		stopCtx, stopCancel := app.transitionStopContext()
		cleanupErr := app.stopChildFn(stopCtx, exited, app.cfg.StopTimeout)
		stopCancel()
		if cleanupErr != nil {
			failure := fmt.Errorf("cleanup exited release %s process group: %w", release, cleanupErr)
			app.failWithChild(failure, exited)
			return
		}

		child, err := app.launch(release)
		if err != nil {
			failure := fmt.Errorf("recovery failed for %s: %w", release, err)
			app.failWithChild(failure, child)
			return
		}
		app.activate(child, release, true, hold)
		app.log("child_recovered", "release", release, "pid", child.pid)
	})
}

func (app *App) Switch(release string) error {
	var result error
	app.withLifecycle(func() {
		app.mu.RLock()
		if app.shutting {
			app.mu.RUnlock()
			result = fmt.Errorf("dog-mini is shutting down")
			return
		}
		previousRelease := app.activeRelease
		oldChild := app.child
		app.mu.RUnlock()
		if oldChild == nil {
			result = fmt.Errorf("no active child")
			return
		}

		app.log("switch_starting", "from", previousRelease, "to", release)
		hold := app.proxy.AcquireHold()
		if hold == 0 {
			result = fmt.Errorf("dog-mini proxy is closed")
			return
		}
		app.mu.Lock()
		app.state = "switching"
		app.mu.Unlock()

		drainCtx, drainCancel := context.WithTimeout(app.ctx, app.cfg.DrainTimeout)
		drainErr := app.proxy.WaitForDrain(drainCtx)
		drainCancel()
		if drainErr != nil {
			failure := fmt.Errorf("drain old release %s: %w", previousRelease, drainErr)
			app.mu.Lock()
			if !app.shutting {
				app.state = "running"
			}
			app.lastError = failure.Error()
			app.mu.Unlock()
			app.proxy.ReleaseHold(hold)
			app.log("switch_drain_failed", "release", previousRelease, "error", drainErr)
			result = failure
			return
		}

		// Remove the old child from the active slot before signaling it. Its
		// monitor can then recognize this as an intentional exit and resolve
		// only its own recovery hold.
		app.mu.Lock()
		if app.child == oldChild {
			app.child = nil
		}
		app.mu.Unlock()

		stopCtx, stopCancel := app.transitionStopContext()
		stopErr := app.stopChildFn(stopCtx, oldChild, app.cfg.StopTimeout)
		stopCancel()
		if stopErr != nil {
			stopFailure := fmt.Errorf("stop old release %s: %w", previousRelease, stopErr)
			app.log("switch_old_stop_failed", "release", previousRelease, "error", stopErr)
			app.failWithChild(stopFailure, oldChild)
			result = stopFailure
			return
		}

		candidate, candidateErr := app.launch(release)
		if candidateErr == nil {
			app.activate(candidate, release, true, hold)
			app.log("switch_complete", "from", previousRelease, "to", release, "pid", candidate.pid)
			return
		}

		candidateFailure := fmt.Errorf("candidate release %s failed: %w", release, candidateErr)
		app.log("switch_candidate_failed", "release", release, "error", candidateErr)
		app.mu.Lock()
		app.state = "recovering"
		app.lastError = candidateFailure.Error()
		app.mu.Unlock()
		if candidate != nil {
			// A non-nil child paired with an error means launch could not prove
			// the candidate's complete process group was removed. This is
			// terminal even if the direct leader has already exited: starting
			// rollback would risk two Litestream/Datasette groups on one volume.
			app.failWithChild(candidateFailure, candidate)
			result = candidateFailure
			return
		}

		rollback, rollbackErr := app.launch(previousRelease)
		if rollbackErr != nil {
			joined := errors.Join(candidateFailure, fmt.Errorf("rollback failed for %s: %w", previousRelease, rollbackErr))
			app.failWithChild(joined, rollback)
			result = joined
			return
		}
		app.activate(rollback, previousRelease, false, hold)
		app.log("switch_rolled_back", "release", previousRelease, "pid", rollback.pid)
		result = candidateFailure
	})
	return result
}

func (app *App) transitionStopContext() (context.Context, context.CancelFunc) {
	// StopTimeout is the SIGTERM grace period. Leave a bounded interval for
	// SIGKILL to be observed and reaped by Fly's injected init process, which
	// checks for orphaned children on an approximately one-second cadence.
	return context.WithTimeout(context.Background(), app.cfg.StopTimeout+3*time.Second)
}

func (app *App) withLifecycle(operation func()) {
	app.lifecyclePending.Add(1)
	app.lifecycleMu.Lock()
	app.lifecyclePending.Add(-1)
	defer app.lifecycleMu.Unlock()
	operation()
}

func (app *App) failWithChild(err error, child *childProcess) {
	// A terminal failure owns a permanent hold. It is intentionally resolved
	// only by proxy.Close during Shutdown/Fly restart.
	app.proxy.AcquireHold()
	app.mu.Lock()
	app.state = "failed"
	app.lastError = err.Error()
	app.child = child
	app.mu.Unlock()
	app.log("failed", "error", err)
	app.terminalOnce.Do(func() {
		app.terminalCh <- err
	})
}

func (app *App) listenerFailed(listener string, err error) {
	app.mu.RLock()
	shutting := app.shutting
	child := app.child
	app.mu.RUnlock()
	if shutting || app.shutdown.Load() {
		return
	}
	app.failWithChild(fmt.Errorf("%s listener stopped unexpectedly: %w", listener, err), child)
}

func (app *App) recordActivity() {
	app.activityMu.Lock()
	app.lastActivity = time.Now()
	cancel := app.suspendCancel
	app.activityMu.Unlock()
	if cancel != nil {
		cancel()
	}
	select {
	case app.activityCh <- struct{}{}:
	default:
	}
}

func (app *App) Shutdown(ctx context.Context) error {
	if app.shutdown.Swap(true) {
		return nil
	}

	if app.cancel != nil {
		app.cancel()
	}
	app.recordActivity()
	app.proxy.Close()
	app.mu.Lock()
	app.shutting = true
	app.state = "stopping"
	app.mu.Unlock()
	var result error
	app.withLifecycle(func() {
		app.mu.Lock()
		child := app.child
		app.child = nil
		app.mu.Unlock()

		if app.publicServer != nil {
			if err := app.publicServer.Shutdown(ctx); err != nil {
				result = errors.Join(result, fmt.Errorf("shutdown public listener: %w", err))
			}
		}
		drainCtx, drainCancel := context.WithTimeout(ctx, app.cfg.DrainTimeout)
		_ = app.proxy.WaitForDrain(drainCtx)
		drainCancel()
		if err := app.stopChildFn(ctx, child, app.cfg.StopTimeout); err != nil {
			result = errors.Join(result, fmt.Errorf("stop child: %w", err))
		}
		if app.adminServer != nil {
			if err := app.adminServer.Shutdown(ctx); err != nil {
				result = errors.Join(result, fmt.Errorf("shutdown admin listener: %w", err))
			}
		}
		app.mu.Lock()
		app.state = "stopped"
		app.mu.Unlock()
	})

	if app.cfg.AdminSocket != "" {
		_ = os.Remove(app.cfg.AdminSocket)
	}
	app.log("stopped")
	return result
}

func (app *App) log(event string, args ...any) {
	values := make([]any, 0, len(args)+2)
	values = append(values, "event", event)
	values = append(values, args...)
	app.cfg.Logger.Info("dog-mini", values...)
}

// WaitReady is useful to launchers that want to distinguish listener startup
// from the initial child's readiness.
func (app *App) WaitReady(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-app.initialDone:
		return app.initialErr
	}
}
