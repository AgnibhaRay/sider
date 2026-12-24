package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	maxCreateBody = 16 << 10
	maxExecBody   = 1 << 20

	// streamWriteTimeout ends an event stream whose reader has stopped reading.
	streamWriteTimeout = 30 * time.Second
)

var ownerPattern = regexp.MustCompile(`^[A-Za-z0-9._:@|+-]{1,128}$`)

type api struct {
	sup       *Supervisor
	log       *slog.Logger
	tokenHash [sha256.Size]byte
	proxy     *httputil.ReverseProxy
}

// newAPI returns the supervisor's HTTP handler. Everything but /health needs
// the admin token.
func newAPI(sup *Supervisor, adminToken string, log *slog.Logger) http.Handler {
	a := &api{sup: sup, log: log, tokenHash: sha256.Sum256([]byte(adminToken))}
	a.proxy = &httputil.ReverseProxy{
		Rewrite: rewriteToChild,
		// Children are on loopback, so environment proxies must not apply.
		Transport: &http.Transport{
			DialContext:           (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
			ResponseHeaderTimeout: 30 * time.Second,
			IdleConnTimeout:       60 * time.Second,
			MaxIdleConnsPerHost:   8,
		},
		ModifyResponse: cleanChildResponse,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() == nil {
				log.Warn("request to a database failed", "database", r.PathValue("id"), "error", err)
			}
			writeError(w, http.StatusBadGateway, "database did not answer")
		},
		ErrorLog: slog.NewLogLogger(log.Handler(), slog.LevelDebug),
	}

	private := http.NewServeMux()
	private.HandleFunc("GET /api/databases", a.list)
	private.HandleFunc("POST /api/databases", a.create)
	private.HandleFunc("GET /api/databases/{id}", a.get)
	private.HandleFunc("DELETE /api/databases/{id}", a.delete)
	private.HandleFunc("POST /api/databases/{id}/token", a.rotateToken)
	private.HandleFunc("GET /api/databases/{id}/stats", a.toChild)
	private.HandleFunc("GET /api/databases/{id}/keys", a.toChild)
	private.HandleFunc("GET /api/databases/{id}/events", a.events)
	private.HandleFunc("POST /api/databases/{id}/exec", a.exec)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.Handle("/", a.authenticate(private))
	return mux
}

type scopeKey struct{}

func requestScope(r *http.Request) scope {
	return r.Context().Value(scopeKey{}).(scope)
}

func (a *api) authenticate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
		hash := sha256.Sum256([]byte(token))
		if subtle.ConstantTimeCompare(hash[:], a.tokenHash[:]) != 1 || !strings.EqualFold(scheme, "Bearer") {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, "admin token required")
			return
		}
		// An empty or repeated header is a caller's mistake. Reading it as "no
		// owner" would show that caller every database.
		var sc scope
		if owners := r.Header.Values("X-Sider-Owner"); len(owners) > 0 {
			if len(owners) != 1 || !ownerPattern.MatchString(owners[0]) {
				writeError(w, http.StatusBadRequest, "invalid X-Sider-Owner")
				return
			}
			sc = scope{limited: true, owner: owners[0]}
		}
		w.Header().Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), scopeKey{}, sc)))
	})
}

func (a *api) list(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"databases": a.sup.List(requestScope(r))})
}

func (a *api) create(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name   string `json:"name"`
		Region string `json:"region"`
	}
	body, ok := readBody(w, r, maxCreateBody)
	if !ok {
		return
	}
	if len(body) > 0 {
		if err := json.Unmarshal(body, &req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
	}
	db, err := a.sup.Create(req.Name, req.Region, requestScope(r).owner)
	if err != nil {
		a.fail(w, "create", err)
		return
	}
	writeJSON(w, http.StatusCreated, db)
}

func (a *api) get(w http.ResponseWriter, r *http.Request) {
	db, err := a.sup.Get(r.PathValue("id"), requestScope(r))
	if err != nil {
		a.fail(w, "get", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"database": db, "snippets": snippets(db, a.sup.cfg.publicHost)})
}

func (a *api) delete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := a.sup.Delete(id, requestScope(r)); err != nil {
		a.fail(w, "delete", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "deleted", "id": id})
}

func (a *api) rotateToken(w http.ResponseWriter, r *http.Request) {
	db, err := a.sup.RotateToken(r.PathValue("id"), requestScope(r))
	if err != nil {
		a.fail(w, "rotate token", err)
		return
	}
	writeJSON(w, http.StatusOK, db)
}

func (a *api) exec(w http.ResponseWriter, r *http.Request) {
	body, ok := readBody(w, r, maxExecBody)
	if !ok {
		return
	}
	r.Body = io.NopCloser(strings.NewReader(string(body)))
	r.ContentLength = int64(len(body))
	a.toChild(w, r)
}

// events relays server-sent events until either side leaves.
func (a *api) events(w http.ResponseWriter, r *http.Request) {
	a.toChild(&streamWriter{ResponseWriter: w, rc: http.NewResponseController(w)}, r)
}

// streamWriter replaces the server's timeout for a whole response with one for
// each write.
type streamWriter struct {
	http.ResponseWriter
	rc *http.ResponseController
}

func (s *streamWriter) Unwrap() http.ResponseWriter { return s.ResponseWriter }

func (s *streamWriter) Write(p []byte) (int, error) {
	if err := s.rc.SetWriteDeadline(time.Now().Add(streamWriteTimeout)); err != nil {
		return 0, err
	}
	return s.ResponseWriter.Write(p)
}

type targetKey struct{}

// toChild forwards /api/databases/{id}/X to /api/X of the database's gateway.
func (a *api) toChild(w http.ResponseWriter, r *http.Request) {
	db, err := a.sup.Get(r.PathValue("id"), requestScope(r))
	if err != nil {
		a.fail(w, "proxy", err)
		return
	}
	if db.Status != statusRunning {
		writeError(w, http.StatusServiceUnavailable, "database is "+db.Status)
		return
	}
	a.proxy.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), targetKey{}, db)))
}

func rewriteToChild(pr *httputil.ProxyRequest) {
	db := pr.In.Context().Value(targetKey{}).(Database)
	path := pr.In.URL.Path
	pr.Out.URL = &url.URL{
		Scheme:   "http",
		Host:     strings.TrimPrefix(db.HTTPEndpoint, "http://"),
		Path:     "/api" + path[strings.LastIndexByte(path, '/'):],
		RawQuery: pr.In.URL.RawQuery,
	}
	pr.Out.Host = ""
	// Start from nothing so the admin token and cookies stay here.
	pr.Out.Header = http.Header{"Authorization": {"Bearer " + db.Token}}
	for _, name := range []string{"Accept", "Content-Type", "Last-Event-Id"} {
		if values := pr.In.Header.Values(name); len(values) > 0 {
			pr.Out.Header[name] = values
		}
	}
}

func cleanChildResponse(resp *http.Response) error {
	// Passed on, this would tell callers that their admin token is wrong.
	if resp.StatusCode == http.StatusUnauthorized {
		return errors.New("database rejected its own token")
	}
	for name := range resp.Header {
		if name == "Set-Cookie" || strings.HasPrefix(name, "Access-Control-") {
			delete(resp.Header, name)
		}
	}
	return nil
}

func readBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, bool) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err == nil {
		return body, true
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("body is larger than %d bytes", limit))
	} else {
		writeError(w, http.StatusBadRequest, "could not read the body")
	}
	return nil, false
}

// fail reports expected errors to the caller and logs the rest, which can
// contain paths.
func (a *api) fail(w http.ResponseWriter, op string, err error) {
	switch {
	case errors.Is(err, errNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, errBadName):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, errQuota), errors.Is(err, errOldProcess):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, errClosing):
		writeError(w, http.StatusServiceUnavailable, err.Error())
	default:
		a.log.Error("request failed", "op", op, "error", err)
		writeError(w, http.StatusInternalServerError, op+" failed; see the supervisor's log")
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

// snippets shows how to connect with Redis clients, which unlike the line
// protocol are safe for any value. Newer ones ask for RESP3 unless told not to,
// and node-redis 6 does not fall back when that is refused.
func snippets(db Database, host string) map[string]string {
	redisURL := fmt.Sprintf("redis://:%s@%s", db.Token, net.JoinHostPort(host, strconv.Itoa(db.TCPPort)))
	return map[string]string{
		"python": fmt.Sprintf(`import redis  # pip install redis

db = redis.Redis.from_url("%s", protocol=2)
db.set("user:101", '{"name": "Alice"}')
print(db.get("user:101"))`, redisURL),

		"node": fmt.Sprintf(`import { createClient } from "redis"; // npm install redis

const db = await createClient({ url: "%s", RESP: 2 }).connect();
await db.set("greeting", "Hello from Node.js");
console.log(await db.get("greeting"));
await db.close();`, redisURL),

		"springboot": fmt.Sprintf(`# application.properties, with spring-boot-starter-data-redis
spring.data.redis.host=%s
spring.data.redis.port=%d
spring.data.redis.password=%s`, host, db.TCPPort, db.Token),

		"netcat": fmt.Sprintf(`printf 'AUTH %s\nPUT mykey myval\nGET mykey\n' | nc %s %d`, db.Token, host, db.TCPPort),
	}
}
