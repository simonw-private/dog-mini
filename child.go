package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"
)

type childProcess struct {
	cmd     *exec.Cmd
	pid     int
	port    int
	release string
	done    chan struct{}

	mu      sync.Mutex
	waitErr error
}

func allocateChildPort() (int, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port, nil
}

func startChild(cfg Config, release string) (*childProcess, error) {
	port, err := allocateChildPort()
	if err != nil {
		return nil, fmt.Errorf("allocate child port: %w", err)
	}

	cmd := exec.Command(cfg.Command, cfg.Args...)
	env := make([]string, 0, len(os.Environ())+2)
	for _, item := range os.Environ() {
		key, _, _ := strings.Cut(item, "=")
		if key == "PORT" || key == "DATASETTE_RUNTIME_RELEASE" {
			continue
		}
		env = append(env, item)
	}
	env = append(env, fmt.Sprintf("PORT=%d", port))
	if release != "current" {
		env = append(env, "DATASETTE_RUNTIME_RELEASE="+release)
	}
	cmd.Env = env
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start child: %w", err)
	}
	child := &childProcess{
		cmd:     cmd,
		pid:     cmd.Process.Pid,
		port:    port,
		release: release,
		done:    make(chan struct{}),
	}
	go func() {
		err := cmd.Wait()
		child.mu.Lock()
		child.waitErr = err
		child.mu.Unlock()
		close(child.done)
	}()
	return child, nil
}

func (child *childProcess) waitError() error {
	child.mu.Lock()
	defer child.mu.Unlock()
	return child.waitErr
}

func waitForChildReady(ctx context.Context, child *childProcess) error {
	client := &http.Client{
		Timeout: 100 * time.Millisecond,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	url := fmt.Sprintf("http://127.0.0.1:%d%s", child.port, childReadinessPath)
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()

	check := func() bool {
		resp, err := client.Get(url)
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		return resp.StatusCode >= 200 && resp.StatusCode < 300
	}
	if check() {
		return nil
	}

	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("readiness %s failed: %w", childReadinessPath, ctx.Err())
		case <-child.done:
			return fmt.Errorf("child exited before readiness: %v", child.waitError())
		case <-ticker.C:
			if check() {
				return nil
			}
		}
	}
}

func stopChild(ctx context.Context, child *childProcess, timeout time.Duration) error {
	if child == nil {
		return nil
	}

	if err := syscall.Kill(-child.pid, syscall.SIGTERM); err != nil && err != syscall.ESRCH {
		return fmt.Errorf("signal child process group: %w", err)
	}

	graceTimer := time.NewTimer(timeout)
	poll := time.NewTicker(10 * time.Millisecond)
	defer graceTimer.Stop()
	defer poll.Stop()
	for {
		gone, err := processGroupGone(child.pid)
		if err != nil {
			return fmt.Errorf("inspect child process group: %w", err)
		}
		if gone {
			return nil
		}
		select {
		case <-ctx.Done():
			goto forceKill
		case <-graceTimer.C:
			goto forceKill
		case <-poll.C:
		}
	}

forceKill:
	if err := syscall.Kill(-child.pid, syscall.SIGKILL); err != nil && err != syscall.ESRCH {
		return fmt.Errorf("kill child process group: %w", err)
	}
	for {
		gone, err := processGroupGone(child.pid)
		if err != nil {
			return fmt.Errorf("confirm child process group exit: %w", err)
		}
		if gone {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("confirm child process group exit: %w", ctx.Err())
		case <-poll.C:
		}
	}
}

func processGroupGone(groupID int) (bool, error) {
	err := syscall.Kill(-groupID, 0)
	switch err {
	case nil, syscall.EPERM:
		return false, nil
	case syscall.ESRCH:
		return true, nil
	default:
		return false, err
	}
}
