package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

type switchRequest struct {
	Release string `json:"release"`
}

func validRelease(release string) bool {
	if release == "image" {
		return true
	}
	if len(release) != 64 {
		return false
	}
	for _, char := range release {
		if (char < '0' || char > '9') && (char < 'a' || char > 'f') {
			return false
		}
	}
	return true
}

func decodeSwitchRequest(reader io.Reader, request *switchRequest) error {
	decoder := json.NewDecoder(io.LimitReader(reader, 4097))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(request); err != nil {
		return fmt.Errorf("invalid JSON: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return fmt.Errorf("request must contain exactly one JSON object")
		}
		return fmt.Errorf("invalid trailing JSON: %w", err)
	}
	if !validRelease(request.Release) {
		return fmt.Errorf("release must be \"image\" or exactly 64 lowercase hexadecimal characters")
	}
	return nil
}

func (app *App) adminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/status", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, app.Status())
	})
	mux.HandleFunc("POST /v1/switch", func(w http.ResponseWriter, r *http.Request) {
		var request switchRequest
		if err := decodeSwitchRequest(r.Body, &request); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		if err := app.Switch(request.Release); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{
				"ok":               false,
				"error":            err.Error(),
				"release":          app.Status().Release,
				"candidate_active": app.candidateActive(request.Release),
			})
			return
		}
		status := app.Status()
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"release": status.Release,
			"pid":     status.PID,
		})
	})
	return mux
}

func (app *App) candidateActive(release string) bool {
	app.mu.RLock()
	defer app.mu.RUnlock()
	return app.child != nil && app.child.release == release
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
