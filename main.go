package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"
)

const (
	defaultAdminSocket  = "/mnt/datasette-runtime/dog-mini.sock"
	defaultActivityLock = "/mnt/datasette-runtime/upgrade.lock"
)

func main() {
	cfg, err := parseOptions(os.Args[1:], os.Getenv)
	if err != nil {
		fmt.Fprintf(os.Stderr, "dog-mini: %v\n", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg); err != nil {
		slog.Error("dog-mini stopped with an error", "error", err)
		os.Exit(1)
	}
}

func parseOptions(args []string, getenv func(string) string) (Config, error) {
	holdTimeout, err := durationEnvironment(getenv, "DOG_MINI_HOLD_TIMEOUT", 30*time.Second)
	if err != nil {
		return Config{}, err
	}
	startupTimeout, err := durationEnvironment(getenv, "DOG_MINI_STARTUP_TIMEOUT", 30*time.Second)
	if err != nil {
		return Config{}, err
	}
	drainTimeout, err := durationEnvironment(getenv, "DOG_MINI_DRAIN_TIMEOUT", 30*time.Second)
	if err != nil {
		return Config{}, err
	}
	stopTimeout, err := durationEnvironment(getenv, "DOG_MINI_STOP_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}
	idleSuspendAfter, err := durationEnvironment(getenv, "DOG_MINI_IDLE_SUSPEND_AFTER", 0)
	if err != nil {
		return Config{}, err
	}

	listen := environmentOr(getenv, "DOG_MINI_LISTEN", ":8000")
	adminSocket := environmentOr(getenv, "DOG_MINI_ADMIN_SOCKET", defaultAdminSocket)
	flyAPISocket := environmentOr(getenv, "DOG_MINI_FLY_API_SOCKET", "/.fly/api")
	activityLock := environmentOr(getenv, "DOG_MINI_ACTIVITY_LOCK", defaultActivityLock)

	flags := flag.NewFlagSet("dog-mini", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.StringVar(&listen, "listen", listen, "public TCP listen address")
	flags.StringVar(&adminSocket, "admin-socket", adminSocket, "Unix admin API socket")
	flags.DurationVar(&holdTimeout, "hold-timeout", holdTimeout, "maximum time to hold a request")
	flags.DurationVar(&startupTimeout, "startup-timeout", startupTimeout, "child readiness timeout")
	flags.DurationVar(&drainTimeout, "drain-timeout", drainTimeout, "in-flight request drain timeout")
	flags.DurationVar(&stopTimeout, "stop-timeout", stopTimeout, "child SIGTERM grace period")
	flags.DurationVar(&idleSuspendAfter, "idle-suspend-after", idleSuspendAfter, "idle duration before Fly suspend; 0 disables")
	flags.StringVar(&flyAPISocket, "fly-api-socket", flyAPISocket, "Fly local API Unix socket")
	flags.StringVar(&activityLock, "activity-lock", activityLock, "runtime-upgrade flock path")
	if err := flags.Parse(args); err != nil {
		return Config{}, err
	}
	childCommand := flags.Args()
	if len(childCommand) == 0 {
		return Config{}, fmt.Errorf("a fixed child command is required after --")
	}

	cfg := Config{
		Listen:           listen,
		AdminSocket:      adminSocket,
		Command:          childCommand[0],
		Args:             append([]string(nil), childCommand[1:]...),
		HoldTimeout:      holdTimeout,
		StartupTimeout:   startupTimeout,
		DrainTimeout:     drainTimeout,
		StopTimeout:      stopTimeout,
		IdleSuspendAfter: idleSuspendAfter,
		FlyAPISocket:     flyAPISocket,
		ActivityLock:     activityLock,
		FlyAppName:       getenv("FLY_APP_NAME"),
		FlyMachineID:     getenv("FLY_MACHINE_ID"),
	}
	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func durationEnvironment(getenv func(string) string, key string, fallback time.Duration) (time.Duration, error) {
	raw := getenv(key)
	if raw == "" {
		return fallback, nil
	}
	duration, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s must be a Go duration: %w", key, err)
	}
	return duration, nil
}

func environmentOr(getenv func(string) string, key, fallback string) string {
	if value := getenv(key); value != "" {
		return value
	}
	return fallback
}

func run(ctx context.Context, cfg Config) error {
	app, err := New(cfg)
	if err != nil {
		return err
	}
	if err := app.Start(ctx); err != nil {
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			return nil
		}
		return err
	}
	if err := app.WaitReady(ctx); err != nil && !errors.Is(err, context.Canceled) {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.DrainTimeout+cfg.StopTimeout+time.Second)
		defer cancel()
		return errors.Join(err, app.Shutdown(shutdownCtx))
	}
	var terminalErr error
	select {
	case <-ctx.Done():
	case terminalErr = <-app.terminalCh:
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.DrainTimeout+cfg.StopTimeout+time.Second)
	defer cancel()
	shutdownErr := app.Shutdown(shutdownCtx)
	if terminalErr != nil {
		return errors.Join(terminalErr, shutdownErr)
	}
	return shutdownErr
}
