package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestBenchDelay(t *testing.T) {
	const delay = 50 * time.Millisecond
	calls := 0
	handler := benchDelay(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		calls++
	}), delay)
	for _, path := range []string{"/books/1001", "/books/1001/authors"} {
		start := time.Now()
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", path, nil))
		if time.Since(start) < delay {
			t.Fatalf("no delay for %s", path)
		}
	}
	// A cancelled context skips the delayed handler only for book reads.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, req := range []*http.Request{
		httptest.NewRequest("GET", "/books/1001", nil),
		httptest.NewRequest("GET", "/health/ready", nil),
		httptest.NewRequest("PUT", "/books/1001", nil),
	} {
		handler.ServeHTTP(httptest.NewRecorder(), req.WithContext(ctx))
	}
	if calls != 4 {
		t.Fatalf("handler called %d times, want 4", calls)
	}
}
