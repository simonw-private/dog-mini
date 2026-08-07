package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

func TestHoldingProxyReleasesOnlyTheOwningLease(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer backend.Close()
	_, portText, err := net.SplitHostPort(backend.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}

	proxy := newHoldingProxy(time.Second, nil)
	proxy.SetTarget(port)
	first := proxy.AcquireHold()
	second := proxy.AcquireHold()

	done := make(chan int, 1)
	go func() {
		recorder := httptest.NewRecorder()
		proxy.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "http://dog-mini/", nil))
		done <- recorder.Code
	}()
	waitForProxyHeld(t, proxy, 1)
	proxy.ReleaseHold(first)
	select {
	case code := <-done:
		t.Fatalf("first lease released another owner's hold; response=%d", code)
	case <-time.After(50 * time.Millisecond):
	}
	proxy.ReleaseHold(second)
	select {
	case code := <-done:
		if code != http.StatusNoContent {
			t.Fatalf("proxied response = %d, want 204", code)
		}
	case <-time.After(time.Second):
		t.Fatal("request remained held after all leases were released")
	}
}

func TestHoldingProxyCloseFailsHeldRequestImmediately(t *testing.T) {
	proxy := newHoldingProxy(5*time.Second, nil)
	lease := proxy.AcquireHold()
	done := make(chan int, 1)
	go func() {
		recorder := httptest.NewRecorder()
		proxy.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "http://dog-mini/", nil))
		done <- recorder.Code
	}()
	waitForProxyHeld(t, proxy, 1)
	proxy.Close()
	proxy.ReleaseHold(lease)
	select {
	case code := <-done:
		if code != http.StatusServiceUnavailable {
			t.Fatalf("closed proxy response = %d, want 503", code)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("closed proxy did not fail held request immediately")
	}
}

func waitForProxyHeld(t *testing.T, proxy *holdingProxy, want int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for {
		_, held, _ := proxy.Counts()
		if held == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("held requests did not reach %d", want)
		case <-time.After(5 * time.Millisecond):
		}
	}
}
