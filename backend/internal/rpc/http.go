package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"self-healing-cluster/backend/internal/consensus"
	"self-healing-cluster/backend/internal/models"
	"self-healing-cluster/backend/internal/telemetry"
	"time"
)

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
func decode(w http.ResponseWriter, r *http.Request, v any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 512<<10)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return errors.New("exactly one JSON object required")
	}
	return nil
}
func Handler(n *consensus.Node, m *telemetry.Monitor, dashboard string, allowChaos bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"node": n.Status(), "metrics": m.Snapshot()})
	})
	mux.HandleFunc("POST /api/command", func(w http.ResponseWriter, r *http.Request) {
		var c models.Command
		if err := decode(w, r, &c); err != nil {
			writeJSON(w, 400, map[string]string{"error": err.Error()})
			return
		}
		if err := c.Validate(); err != nil {
			writeJSON(w, 400, map[string]string{"error": err.Error()})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
		defer cancel()
		result, err := n.Submit(ctx, c)
		if err != nil {
			code := http.StatusServiceUnavailable
			if errors.Is(err, consensus.ErrNotLeader) || errors.Is(err, consensus.ErrTransfer) {
				code = http.StatusConflict
			}
			writeJSON(w, code, map[string]string{"error": err.Error(), "leader_id": n.Status().LeaderID})
			return
		}
		writeJSON(w, 200, result)
	})
	mux.HandleFunc("POST /api/transfer", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Target string `json:"target"`
		}
		if err := decode(w, r, &req); err != nil {
			writeJSON(w, 400, map[string]string{"error": err.Error()})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
		defer cancel()
		if err := n.Transfer(ctx, req.Target); err != nil {
			writeJSON(w, 409, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]bool{"transferred": true})
	})
	if allowChaos {
		mux.HandleFunc("POST /api/chaos", func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				Degraded bool `json:"degraded"`
			}
			if err := decode(w, r, &req); err != nil {
				writeJSON(w, 400, map[string]string{"error": err.Error()})
				return
			}
			m.Force(req.Degraded)
			writeJSON(w, 200, req)
		})
	}
	if dashboard != "" {
		mux.Handle("GET /", http.FileServer(http.Dir(dashboard)))
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Read-only cross-origin status permits a local dashboard to poll all nodes.
		// Mutations are intentionally not CORS-enabled.
		if r.Method == http.MethodGet && r.URL.Path == "/api/status" {
			w.Header().Set("Access-Control-Allow-Origin", "*")
		}
		w.Header().Set("X-Content-Type-Options", "nosniff")
		mux.ServeHTTP(w, r)
	})
}
