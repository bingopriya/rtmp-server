package main

import (
	"fmt"
	"net"
	"net/http"
	"sync/atomic"
)

type serverMetrics struct {
	activeConnections      atomic.Int64
	totalConnections       atomic.Uint64
	totalPublisherSessions atomic.Uint64
	totalViewerSessions    atomic.Uint64
	totalBytesReceived     atomic.Uint64
	totalBytesSent         atomic.Uint64
}

type metricsConn struct {
	net.Conn
	bytesReceived *atomic.Uint64
	bytesSent     *atomic.Uint64
}

func (c *metricsConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.bytesReceived.Add(uint64(n))
	return n, err
}

func (c *metricsConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.bytesSent.Add(uint64(n))
	return n, err
}

type metricsHandler struct {
	server *server
}

func (h metricsHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	s := h.server
	s.mutex.Lock()
	publisherActive := s.publisher != nil
	viewers := len(s.players)
	tracks := len(s.tracks)
	s.mutex.Unlock()

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "# HELP rtmp_connections_active Current number of connected RTMP clients.\n")
	fmt.Fprintf(w, "# TYPE rtmp_connections_active gauge\nrtmp_connections_active %d\n", s.metrics.activeConnections.Load())
	fmt.Fprintf(w, "# HELP rtmp_connections_total Total number of accepted RTMP clients.\n")
	fmt.Fprintf(w, "# TYPE rtmp_connections_total counter\nrtmp_connections_total %d\n", s.metrics.totalConnections.Load())
	fmt.Fprintf(w, "# HELP rtmp_publisher_active Whether a publisher is connected (0 or 1).\n")
	fmt.Fprintf(w, "# TYPE rtmp_publisher_active gauge\nrtmp_publisher_active %d\n", boolToInt(publisherActive))
	fmt.Fprintf(w, "# HELP rtmp_viewers_active Current number of connected viewers.\n")
	fmt.Fprintf(w, "# TYPE rtmp_viewers_active gauge\nrtmp_viewers_active %d\n", viewers)
	fmt.Fprintf(w, "# HELP rtmp_tracks_active Current number of tracks in the published stream.\n")
	fmt.Fprintf(w, "# TYPE rtmp_tracks_active gauge\nrtmp_tracks_active %d\n", tracks)
	fmt.Fprintf(w, "# HELP rtmp_publisher_sessions_total Total number of publisher sessions.\n")
	fmt.Fprintf(w, "# TYPE rtmp_publisher_sessions_total counter\nrtmp_publisher_sessions_total %d\n", s.metrics.totalPublisherSessions.Load())
	fmt.Fprintf(w, "# HELP rtmp_viewer_sessions_total Total number of viewer sessions.\n")
	fmt.Fprintf(w, "# TYPE rtmp_viewer_sessions_total counter\nrtmp_viewer_sessions_total %d\n", s.metrics.totalViewerSessions.Load())
	fmt.Fprintf(w, "# HELP rtmp_bytes_received_total Total bytes received on RTMP connections.\n")
	fmt.Fprintf(w, "# TYPE rtmp_bytes_received_total counter\nrtmp_bytes_received_total %d\n", s.metrics.totalBytesReceived.Load())
	fmt.Fprintf(w, "# HELP rtmp_bytes_sent_total Total bytes sent on RTMP connections.\n")
	fmt.Fprintf(w, "# TYPE rtmp_bytes_sent_total counter\nrtmp_bytes_sent_total %d\n", s.metrics.totalBytesSent.Load())
}

func boolToInt(value bool) int {
	if value {
		return 1
	}
	return 0
}
