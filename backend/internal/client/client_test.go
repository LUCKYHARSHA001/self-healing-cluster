package client

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"self-healing-cluster/backend/internal/models"
)

func TestLeaderDiscoveryBypassesSlowEndpoint(t *testing.T) {
	slowStarted := make(chan struct{})
	slowCanceled := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(slowStarted)
		<-r.Context().Done()
		close(slowCanceled)
	}))
	defer slow.Close()
	fast := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-slowStarted:
		case <-r.Context().Done():
			return
		}
		fmt.Fprint(w, `{"node":{"id":"fast","role":"leader"}}`)
	}))
	defer fast.Close()
	c := New([]string{slow.URL, fast.URL})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	url, err := c.Leader(ctx)
	if err != nil || url != fast.URL {
		t.Fatalf("healthy leader blocked by slow peer: %q %v", url, err)
	}
	select {
	case <-slowCanceled:
	case <-time.After(time.Second):
		t.Fatal("losing probe not canceled")
	}
}

func TestLeaderDiscoveryHonorsCancellation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer server.Close()
	c := New([]string{server.URL})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := c.Leader(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context deadline, got %v", err)
	}
	canceled, stop := context.WithCancel(context.Background())
	stop()
	if _, err := c.Leader(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
}

func TestDiscoveryRejectsFollowersAndFaultedLeaders(t *testing.T) {
	for _, body := range []string{`{"node":{"role":"follower"}}`, `{"node":{"role":"leader","storage_error":"disk failed"}}`, `invalid`} {
		t.Run(body, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, body) }))
			defer s.Close()
			if _, err := New([]string{s.URL}).Leader(context.Background()); err == nil {
				t.Fatal("invalid leader accepted")
			}
		})
	}
	if _, err := New(nil).Leader(context.Background()); err == nil {
		t.Fatal("empty membership accepted")
	}
}

func TestSubmitDoesNotRetryUnknownMutation(t *testing.T) {
	var attempts atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/status" {
			fmt.Fprint(w, `{"node":{"role":"leader"}}`)
			return
		}
		attempts.Add(1)
		http.Error(w, "outcome unknown", http.StatusServiceUnavailable)
	}))
	defer s.Close()
	_, err := New([]string{s.URL}).Submit(context.Background(), models.Command{Op: "set", Key: "x", Value: "v"})
	if err == nil || attempts.Load() != 1 {
		t.Fatalf("mutation attempts=%d err=%v", attempts.Load(), err)
	}
}
