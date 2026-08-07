package main

import (
	"fmt"
	"log/slog"
	"os"
	"time"
)

const childReadinessPath = "/-/launched"

type Config struct {
	Listen         string
	AdminSocket    string
	Command        string
	Args           []string
	HoldTimeout    time.Duration
	StartupTimeout time.Duration
	DrainTimeout   time.Duration
	StopTimeout    time.Duration

	IdleSuspendAfter time.Duration
	FlyAPISocket     string
	ActivityLock     string
	FlyAppName       string
	FlyMachineID     string

	Logger *slog.Logger
}

func (cfg *Config) applyDefaults() {
	if cfg.Listen == "" {
		cfg.Listen = ":8000"
	}
	if cfg.HoldTimeout == 0 {
		cfg.HoldTimeout = 30 * time.Second
	}
	if cfg.StartupTimeout == 0 {
		cfg.StartupTimeout = 30 * time.Second
	}
	if cfg.DrainTimeout == 0 {
		cfg.DrainTimeout = 30 * time.Second
	}
	if cfg.StopTimeout == 0 {
		cfg.StopTimeout = 10 * time.Second
	}
	if cfg.FlyAPISocket == "" {
		cfg.FlyAPISocket = "/.fly/api"
	}
	if cfg.FlyAppName == "" {
		cfg.FlyAppName = os.Getenv("FLY_APP_NAME")
	}
	if cfg.FlyMachineID == "" {
		cfg.FlyMachineID = os.Getenv("FLY_MACHINE_ID")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewJSONHandler(os.Stderr, nil))
	}
}

func (cfg Config) validate() error {
	if cfg.AdminSocket == "" {
		return fmt.Errorf("admin socket is required")
	}
	if cfg.Command == "" {
		return fmt.Errorf("exactly one child command is required")
	}
	for name, value := range map[string]time.Duration{
		"hold timeout":    cfg.HoldTimeout,
		"startup timeout": cfg.StartupTimeout,
		"drain timeout":   cfg.DrainTimeout,
		"stop timeout":    cfg.StopTimeout,
	} {
		if value <= 0 {
			return fmt.Errorf("%s must be positive", name)
		}
	}
	if cfg.IdleSuspendAfter < 0 {
		return fmt.Errorf("idle suspend duration must not be negative")
	}
	if cfg.IdleSuspendAfter > 0 {
		if cfg.ActivityLock == "" {
			return fmt.Errorf("activity lock is required when idle suspend is enabled")
		}
		if cfg.FlyAppName == "" || cfg.FlyMachineID == "" {
			return fmt.Errorf("FLY_APP_NAME and FLY_MACHINE_ID are required when idle suspend is enabled")
		}
	}
	return nil
}
