package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync"
	"time"
)

type holdingProxy struct {
	mu          sync.Mutex
	target      *url.URL
	nextHold    uint64
	holds       map[holdToken]struct{}
	epoch       *gateEpoch
	closed      *gateFailure
	holdTimeout time.Duration
	inFlight    int
	held        int
	total       int64
	onActivity  func()
}

type holdToken uint64

type gateFailure struct {
	status  int
	message string
}

type gateEpoch struct {
	done    chan struct{}
	failure *gateFailure
	closed  bool
}

func newHoldingProxy(holdTimeout time.Duration, onActivity func()) *holdingProxy {
	return &holdingProxy{
		holds:       make(map[holdToken]struct{}),
		epoch:       &gateEpoch{done: make(chan struct{})},
		holdTimeout: holdTimeout,
		onActivity:  onActivity,
	}
}

func (p *holdingProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if p.onActivity != nil {
		p.onActivity()
	}

	for {
		p.mu.Lock()
		if p.closed != nil {
			failure := *p.closed
			p.mu.Unlock()
			http.Error(w, failure.message, failure.status)
			return
		}
		if len(p.holds) > 0 || p.target == nil {
			epoch := p.epoch
			p.held++
			p.mu.Unlock()

			timer := time.NewTimer(p.holdTimeout)
			select {
			case <-epoch.done:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
			case <-timer.C:
				p.mu.Lock()
				p.held--
				p.mu.Unlock()
				http.Error(w, "service temporarily unavailable (hold timeout)", http.StatusServiceUnavailable)
				return
			case <-r.Context().Done():
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				p.mu.Lock()
				p.held--
				p.mu.Unlock()
				return
			}

			p.mu.Lock()
			p.held--
			failure := epoch.failure
			p.mu.Unlock()
			if failure != nil {
				http.Error(w, failure.message, failure.status)
				return
			}
			continue
		}

		target := *p.target
		p.inFlight++
		p.total++
		p.mu.Unlock()

		proxy := httputil.NewSingleHostReverseProxy(&target)
		proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) {
			http.Error(w, "backend temporarily unavailable", http.StatusBadGateway)
		}
		proxy.ServeHTTP(w, r)

		p.mu.Lock()
		p.inFlight--
		p.mu.Unlock()
		if p.onActivity != nil {
			p.onActivity()
		}
		return
	}
}

func (p *holdingProxy) AcquireHold() holdToken {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed != nil {
		return 0
	}
	if len(p.holds) == 0 && p.target != nil {
		p.epoch = &gateEpoch{done: make(chan struct{})}
	}
	p.nextHold++
	token := holdToken(p.nextHold)
	p.holds[token] = struct{}{}
	return token
}

func (p *holdingProxy) SetTarget(port int) {
	target, _ := url.Parse(fmt.Sprintf("http://127.0.0.1:%d", port))
	p.mu.Lock()
	p.target = target
	p.openIfReadyLocked()
	p.mu.Unlock()
}

func (p *holdingProxy) ReleaseHold(token holdToken) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if token == 0 || p.closed != nil {
		return
	}
	if _, exists := p.holds[token]; !exists {
		return
	}
	delete(p.holds, token)
	p.openIfReadyLocked()
}

func (p *holdingProxy) ActivateHold(token holdToken, port int) {
	target, _ := url.Parse(fmt.Sprintf("http://127.0.0.1:%d", port))
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed != nil {
		return
	}
	p.target = target
	delete(p.holds, token)
	p.openIfReadyLocked()
}

func (p *holdingProxy) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed != nil {
		return
	}
	failure := &gateFailure{
		status:  http.StatusServiceUnavailable,
		message: "service shutting down",
	}
	p.closed = failure
	p.holds = make(map[holdToken]struct{})
	if !p.epoch.closed {
		p.epoch.failure = failure
		p.epoch.closed = true
		close(p.epoch.done)
	}
}

func (p *holdingProxy) openIfReadyLocked() {
	if p.closed != nil || len(p.holds) != 0 || p.target == nil || p.epoch.closed {
		return
	}
	p.epoch.closed = true
	close(p.epoch.done)
}

func (p *holdingProxy) WaitForDrain(ctx context.Context) error {
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		p.mu.Lock()
		inFlight := p.inFlight
		p.mu.Unlock()
		if inFlight == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (p *holdingProxy) Counts() (inFlight, held int, total int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.inFlight, p.held, p.total
}
