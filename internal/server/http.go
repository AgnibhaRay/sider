package server

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/AgnibhaRay/sider/v2/engine"
)

const (
	defaultKeyLimit = 1000
	maxKeyLimit     = 10000
	maxKeysBytes    = 16 << 20 // keys and values per /api/keys page
	streamWriteWait = 30 * time.Second
)

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /ready", s.handleReady)
	mux.Handle("GET /metrics", s.private(s.handleMetrics))
	mux.Handle("GET /api/stats", s.private(s.handleStats))
	mux.Handle("GET /api/keys", s.private(s.handleKeys))
	mux.Handle("GET /api/events", s.private(s.handleEvents))
	mux.Handle("GET /api/monitor", s.private(s.handleEvents)) // name used by the web console
	mux.Handle("GET /ws/monitor", s.private(s.handleWebSocket))
	mux.Handle("POST /api/backup", s.private(s.handleBackup))
	mux.Handle("GET /api/replication", s.private(s.handleReplication))
	mux.Handle("POST /api/replication/role", s.private(s.handleRole))
	mux.Handle("POST /api/replication/forget", s.private(s.handleForget))
	mux.HandleFunc("POST /api/exec", s.handleExec) // checks the token itself
	return s.browserPolicy(mux)
}

// browserPolicy answers CORS and, when there is no token to protect the
// database, refuses requests that a web page made a visitor's browser send.
func (s *Server) browserPolicy(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		allowed := origin != "" && (slices.Contains(s.cfg.CORSOrigins, origin) || slices.Contains(s.cfg.CORSOrigins, "*"))
		w.Header().Add("Vary", "Origin")
		if allowed {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Requested-With")
			w.Header().Set("Access-Control-Max-Age", "600")
		}
		if s.cfg.AuthToken == "" && r.URL.Path != "/health" && r.URL.Path != "/ready" {
			if origin != "" && !allowed {
				writeError(w, http.StatusForbidden, "origin not allowed; see --cors-origins")
				return
			}
			// DNS rebinding makes a page same-origin with a loopback server, but
			// the Host header still carries the page's own name.
			if !allowed && loopbackRequest(r) && !localHost(r.Host) {
				writeError(w, http.StatusForbidden, "unexpected Host header; set an auth token to use other host names")
				return
			}
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func loopbackRequest(r *http.Request) bool {
	addr, ok := r.Context().Value(http.LocalAddrContextKey).(net.Addr)
	return ok && isLoopback(addr)
}

func isLoopback(addr net.Addr) bool {
	tcp, ok := addr.(*net.TCPAddr)
	return ok && tcp.IP.IsLoopback()
}

func localHost(host string) bool {
	if name, _, err := net.SplitHostPort(host); err == nil {
		host = name
	}
	host = strings.Trim(host, "[]")
	return host == "" || strings.EqualFold(host, "localhost") || net.ParseIP(host) != nil
}

func bearer(r *http.Request) (token string, ok bool) {
	scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	return strings.TrimSpace(token), strings.EqualFold(scheme, "Bearer")
}

func (s *Server) bearerAuthorized(r *http.Request) bool {
	if s.cfg.AuthToken == "" {
		return true
	}
	token, ok := bearer(r)
	return ok && s.authorized(token)
}

func (s *Server) private(h http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.bearerAuthorized(r) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, "authentication required")
			return
		}
		h(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "ok", "name": s.cfg.Name, "version": s.cfg.Version, "time": time.Now().Unix(),
	})
}

func (s *Server) handleReady(w http.ResponseWriter, _ *http.Request) {
	if s.ctx.Err() != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unavailable", "error": errShuttingDown.Error()})
		return
	}
	err := s.store.Health()
	if err == nil {
		err = s.loaded()
	}
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unavailable", "error": s.errText(err)})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	s.writeMetrics(w)
}

func (s *Server) handleStats(w http.ResponseWriter, _ *http.Request) {
	st := s.store.Stats()
	out := map[string]any{
		"read_only":           s.store.Health() != nil,
		"immutable_memtables": st.ImmutableMemtables,
		"wal_syncs":           st.WALSyncs,
		"flushes":             st.Flushes,
		"flush_failures":      st.FlushFailures,
		"compactions":         st.Compactions,
		"role":                s.replicationStatus().Role,
	}
	for _, f := range s.statFields(st) {
		out[f.name] = f.value
	}
	writeJSON(w, http.StatusOK, out)
}

type keyInfo struct {
	Key     string `json:"key"`
	Value   string `json:"value"`
	TTL     int64  `json:"ttl"`
	Tier    string `json:"tier"`
	Expires string `json:"expires,omitempty"`
	// "base64" when the key or value is not valid UTF-8 and so could not be sent
	// as JSON text.
	KeyEncoding   string `json:"key_encoding,omitempty"`
	ValueEncoding string `json:"value_encoding,omitempty"`
}

func jsonText(b string) (text, encoding string) {
	if utf8.ValidString(b) {
		return b, ""
	}
	return base64.StdEncoding.EncodeToString([]byte(b)), "base64"
}

// handleKeys lists live keys containing q in key order. A page ends at limit
// keys or maxKeysBytes of data; next_cursor is present when there is more.
func (s *Server) handleKeys(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	limit := defaultKeyLimit
	if v := query.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			writeError(w, http.StatusBadRequest, "limit must be a positive integer")
			return
		}
		limit = min(n, maxKeyLimit)
	}
	position, err := base64.RawURLEncoding.DecodeString(query.Get("cursor"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid cursor")
		return
	}
	q, after := query.Get("q"), string(position)

	keys := []keyInfo{}
	size, more := 0, false
scan:
	for r.Context().Err() == nil {
		// Values are fetched one by one so that a page of large values never has
		// to fit in memory.
		page, next, err := s.store.Scan(engine.ScanOptions{After: after, Limit: 1000, KeysOnly: true})
		if errors.Is(err, engine.ErrLoading) {
			writeError(w, http.StatusServiceUnavailable, s.errText(err))
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, s.errText(err))
			return
		}
		for _, found := range page {
			if !strings.Contains(found.Key, q) {
				after = found.Key
				continue
			}
			if len(keys) == limit || size >= maxKeysBytes {
				more = true
				break scan
			}
			after = found.Key
			entry, err := s.store.Get(found.Key)
			if absent(err) {
				continue
			}
			if err != nil {
				writeError(w, http.StatusInternalServerError, s.errText(err))
				return
			}
			size += len(found.Key) + len(entry.Value)
			info := keyInfo{TTL: ttlSeconds(entry), Tier: entry.Tier}
			info.Key, info.KeyEncoding = jsonText(found.Key)
			info.Value, info.ValueEncoding = jsonText(string(entry.Value))
			if !entry.ExpiresAt.IsZero() {
				info.Expires = entry.ExpiresAt.Format(time.RFC3339)
			}
			keys = append(keys, info)
		}
		if next == "" {
			break
		}
		after = next
	}
	out := map[string]any{"count": len(keys), "keys": keys}
	if more {
		out["next_cursor"] = base64.RawURLEncoding.EncodeToString([]byte(after))
	}
	writeJSON(w, http.StatusOK, out)
}

// handleExec runs one line-protocol command. The token may be in the body
// instead of the Authorization header, but then the body has to be small.
func (s *Server) handleExec(w http.ResponseWriter, r *http.Request) {
	var payload struct {
		Command string `json:"command"`
		Token   string `json:"token"`
	}
	session := &lineSession{addr: r.RemoteAddr + " (HTTP)", authed: s.bearerAuthorized(r)}
	limit := int64(s.maxLine()) * 3 / 2 // JSON escapes take room
	if !session.authed {
		limit = unauthLine
	}
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		var tooLarge *http.MaxBytesError
		switch {
		case !errors.As(err, &tooLarge):
			writeError(w, http.StatusBadRequest, "invalid JSON payload")
		case session.authed:
			writeError(w, http.StatusRequestEntityTooLarge, "request too large")
		default:
			writeError(w, http.StatusRequestEntityTooLarge, "request too large without a valid Authorization header")
		}
		return
	}
	session.authed = session.authed || payload.Token != "" && s.authorized(payload.Token)
	reply, _ := s.execLine(session, payload.Command)
	status := http.StatusOK
	if !session.authed && strings.HasPrefix(reply, "ERR NOAUTH") {
		status = http.StatusUnauthorized
	}
	out := map[string]any{"command": payload.Command}
	text, encoding := jsonText(reply)
	out["response"] = text
	if encoding != "" {
		out["response_encoding"] = encoding
	}
	writeJSON(w, status, out)
}

// handleBackup makes a backup, with the name in the body if there is one, and
// answers when it is durable.
func (s *Server) handleBackup(w http.ResponseWriter, r *http.Request) {
	var payload struct {
		Name *string `json:"name"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4<<10)
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil && err != io.EOF {
		writeError(w, http.StatusBadRequest, "invalid JSON payload")
		return
	}
	name := newBackupName(time.Now())
	if payload.Name != nil {
		name = *payload.Name
	}
	// Copying to another disk can take longer than the server's timeouts.
	rc := http.NewResponseController(w)
	rc.SetReadDeadline(time.Time{})
	rc.SetWriteDeadline(time.Time{})
	err := s.backup(name)
	rc.SetWriteDeadline(time.Now().Add(streamWriteWait))
	if err == nil {
		writeJSON(w, http.StatusOK, map[string]string{"name": name})
		return
	}
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, errBackupsOff):
		status = http.StatusNotFound
	case errors.Is(err, errBackupName):
		status = http.StatusBadRequest
	case errors.Is(err, errBackupExists), errors.Is(err, errBackupRunning):
		status = http.StatusConflict
	case errors.Is(err, errShuttingDown), errors.Is(err, engine.ErrLoading):
		status = http.StatusServiceUnavailable
	}
	writeError(w, status, s.errText(err))
}

// handleEvents streams command events as server-sent events.
func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	rc := http.NewResponseController(w)
	// The server's request timeouts would otherwise end the stream.
	rc.SetReadDeadline(time.Time{})
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-store")
	h.Set("X-Accel-Buffering", "no")

	feed, stop := s.hub.watch()
	defer stop()
	send := func(format string, args ...any) bool {
		rc.SetWriteDeadline(time.Now().Add(streamWriteWait))
		if _, err := fmt.Fprintf(w, format, args...); err != nil {
			return false
		}
		return rc.Flush() == nil
	}
	hello, _ := json.Marshal(map[string]string{"status": "connected", "name": s.cfg.Name})
	if !send("event: connected\ndata: %s\n\n", hello) {
		return
	}
	heartbeat := time.NewTicker(s.sseHeartbeat)
	defer heartbeat.Stop()
	for {
		ok := true
		select {
		case <-r.Context().Done():
			return
		case <-s.ctx.Done():
			return
		case <-heartbeat.C:
			ok = send(": keep-alive\n\n")
		case event := <-feed:
			data, _ := json.Marshal(event)
			ok = send("data: %s\n\n", data)
		}
		if !ok {
			return
		}
	}
}

// limitListener refuses connections beyond a maximum by closing them at once.
type limitListener struct {
	net.Listener
	max      int64
	active   atomic.Int64
	onRefuse func()
}

func (l *limitListener) Accept() (net.Conn, error) {
	for {
		nc, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if l.active.Add(1) <= l.max {
			return &limitedConn{Conn: nc, release: sync.OnceFunc(func() { l.active.Add(-1) })}, nil
		}
		l.active.Add(-1)
		nc.Close()
		l.onRefuse()
	}
}

type limitedConn struct {
	net.Conn
	release func()
}

func (c *limitedConn) Close() error {
	defer c.release()
	return c.Conn.Close()
}
