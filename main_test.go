package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bluenviron/gortmplib"
)

func TestHandleMetrics(t *testing.T) {
	s := &server{
		publisher: &gortmplib.ServerConn{},
		players: map[*player]struct{}{
			{}: {},
			{}: {},
		},
	}
	s.metrics.activeConnections.Store(3)
	s.metrics.totalConnections.Store(8)
	s.metrics.totalPublisherSessions.Store(2)
	s.metrics.totalViewerSessions.Store(5)
	s.metrics.totalBytesReceived.Store(1024)
	s.metrics.totalBytesSent.Store(2048)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	metricsHandler{server: s}.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("unexpected status: got %d, want %d", rec.Code, http.StatusOK)
	}
	if got := rec.Header().Get("Content-Type"); got != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("unexpected content type: %q", got)
	}

	for _, metric := range []string{
		"rtmp_connections_active 3",
		"rtmp_connections_total 8",
		"rtmp_publisher_active 1",
		"rtmp_viewers_active 2",
		"rtmp_tracks_active 0",
		"rtmp_publisher_sessions_total 2",
		"rtmp_viewer_sessions_total 5",
		"rtmp_bytes_received_total 1024",
		"rtmp_bytes_sent_total 2048",
	} {
		if !strings.Contains(rec.Body.String(), metric+"\n") {
			t.Errorf("metrics response does not contain %q", metric)
		}
	}
}

func TestHandleMetricsRejectsNonGet(t *testing.T) {
	s := &server{}
	req := httptest.NewRequest(http.MethodPost, "/metrics", nil)
	rec := httptest.NewRecorder()

	metricsHandler{server: s}.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("unexpected status: got %d, want %d", rec.Code, http.StatusMethodNotAllowed)
	}
	if got := rec.Header().Get("Allow"); got != http.MethodGet {
		t.Fatalf("unexpected Allow header: %q", got)
	}
}
