package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The supervisor under test runs this test binary as its "sider" server. The
// environment selects how it behaves; it is read again at every start.
const (
	fakeEnv     = "FAKE_SIDER"      // "1" makes the binary act as the child
	fakeModeEnv = "FAKE_SIDER_MODE" // see fakeChild
	fakeLogEnv  = "FAKE_SIDER_LOG"  // file that receives one line per event
)

func TestMain(m *testing.M) {
	if os.Getenv(fakeEnv) == "1" {
		fakeChild()
		return
	}
	os.Exit(m.Run())
}

func fakeLog(format string, args ...any) {
	f, err := os.OpenFile(os.Getenv(fakeLogEnv), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		panic(err)
	}
	defer f.Close()
	fmt.Fprintf(f, format+"\n", args...)
}

func fakeChild() {
	port := flag.String("port", "", "")
	httpPort := flag.String("http-port", "", "")
	dataDir := flag.String("data-dir", "", "")
	walFile := flag.String("wal-file", "", "")
	name := flag.String("name", "", "")
	flag.Parse()
	token := os.Getenv("SIDER_AUTH_TOKEN")
	mode := os.Getenv(fakeModeEnv)
	id := filepath.Base(filepath.Dir(*dataDir))

	started, _ := json.Marshal(map[string]any{
		"port": *port, "http_port": *httpPort, "wal": *walFile, "name": *name, "token": token,
		"token_in_argv": strings.Contains(strings.Join(os.Args, " "), token),
		"admin_in_env":  os.Getenv(adminTokenEnv) != "",
	})
	fakeLog("start %s %s", id, started)
	if mode == "exit" {
		fmt.Println("fake child refuses to start")
		os.Exit(3)
	}
	if mode == "hang" {
		time.Sleep(time.Minute)
	}

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM)
	if mode == "ignore-term" {
		signal.Ignore(syscall.SIGTERM)
	}
	go func() {
		<-signals
		time.Sleep(200 * time.Millisecond) // a flush in progress
		_, err := os.Stat(*dataDir)
		fakeLog("stop %s data-present=%v", id, err == nil)
		os.Exit(0)
	}()

	ln, err := net.Listen("tcp", *port)
	if err != nil {
		panic(err)
	}
	go io.Copy(io.Discard, listenerReader{ln})

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {})
	private := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if mode == "reject-token" || r.Header.Get("Authorization") != "Bearer "+token {
				http.Error(w, "no", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Access-Control-Allow-Origin", "*")
			h(w, r)
		}
	}
	mux.HandleFunc("GET /api/stats", private(func(w http.ResponseWriter, r *http.Request) {
		headers, _ := json.Marshal(r.Header)
		fmt.Fprintf(w, `{"name":%q,"pid":%d,"headers":%s}`, *name, os.Getpid(), headers)
	}))
	mux.HandleFunc("GET /api/keys", private(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"query":%q}`, r.URL.RawQuery)
	}))
	mux.HandleFunc("POST /api/exec", private(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), "CRASH") {
			os.Exit(1)
		}
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprintf(w, `{"got":%s}`, body)
	}))
	mux.HandleFunc("GET /api/events", private(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for i := 0; ; i++ {
			fmt.Fprintf(w, "data: %d\n\n", i)
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
				fakeLog("events-closed %s", id)
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}))
	panic(http.ListenAndServe(*httpPort, mux))
}

// listenerReader accepts and drops connections for as long as it is read.
type listenerReader struct{ net.Listener }

func (l listenerReader) Read([]byte) (int, error) {
	conn, err := l.Accept()
	if err == nil {
		conn.Close()
	}
	return 0, err
}

func readLines(t *testing.T, path string) []string {
	t.Helper()
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var lines []string
	for sc := bufio.NewScanner(f); sc.Scan(); {
		lines = append(lines, sc.Text())
	}
	return lines
}
