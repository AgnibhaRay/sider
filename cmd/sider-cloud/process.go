package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
)

const maxLogBytes = 10 << 20

var errRestart = errors.New("restart requested")

func (i *instance) logPath() string { return filepath.Join(i.rec.dir(), "instance.log") }

// supervise keeps the database's process running until a stop is requested.
func (s *Supervisor) supervise(inst *instance) {
	// Linux signals the child when the thread that started it ends, so that
	// thread must live as long as this function.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	defer close(inst.done)

	backoff := s.cfg.minBackoff
	for {
		started := time.Now()
		err := s.runChild(inst)
		if err == nil {
			s.setStatus(inst, statusStopped, "")
			return
		}
		if err == errRestart {
			continue
		}
		select {
		case inst.failed <- err:
		default:
		}
		if time.Since(started) >= s.cfg.stableAfter {
			backoff = s.cfg.minBackoff
		}
		s.setStatus(inst, statusRestarting, err.Error())
		s.cfg.log.Error("database process is down", "database", inst.rec.ID, "error", err, "retry_in", backoff)

		timer := time.NewTimer(backoff)
		select {
		case <-inst.stop:
			timer.Stop()
			s.setStatus(inst, statusStopped, "")
			return
		case gone := <-inst.restart:
			timer.Stop()
			// Ours is gone, but one may be left from a supervisor that was killed.
			if listening(inst.rec.httpAddr()) {
				gone <- errOldProcess
			}
			close(gone)
		case <-timer.C:
		}
		backoff = min(backoff*2, s.cfg.maxBackoff)
	}
}

func (s *Supervisor) setStatus(inst *instance, status, lastError string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	inst.status, inst.lastError = status, lastError
}

// runChild runs the process once. It returns nil if it was stopped on request,
// errRestart if it is to be started again, and another error if it could not start
// or exited by itself. In no case is a process left.
func (s *Supervisor) runChild(inst *instance) error {
	select {
	case <-inst.stop:
		return nil
	default:
	}
	rec := inst.rec
	// Without this check the health probe could mistake another process, such
	// as a child that outlived a killed supervisor, for ours.
	if listening(rec.httpAddr()) {
		return fmt.Errorf("port %d is already being served by another process", rec.HTTPPort)
	}
	if err := os.MkdirAll(rec.DataDir, 0o700); err != nil {
		return err
	}
	out, err := openLog(inst.logPath())
	if err != nil {
		return err
	}
	defer out.Close()

	cmd := exec.Command(s.cfg.siderBin,
		"--port", net.JoinHostPort(s.cfg.tcpBind, strconv.Itoa(rec.TCPPort)),
		"--http-port", rec.httpAddr(),
		"--data-dir", rec.DataDir,
		"--wal-file", rec.WALPath,
		"--name", rec.Name,
	)
	s.mu.Lock()
	cmd.Env = childEnv(inst.token)
	s.mu.Unlock()
	cmd.Stdout, cmd.Stderr = out, out
	cmd.SysProcAttr = childAttr()
	if err := cmd.Start(); err != nil {
		return err
	}
	s.setStatus(inst, statusStarting, "")

	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	healthy := make(chan struct{})
	go s.waitHealthy(ctx, rec, healthy)

	end := func() {
		if err := terminate(cmd.Process); err != nil && !errors.Is(err, os.ErrProcessDone) {
			s.cfg.log.Warn("could not signal the process", "database", rec.ID, "error", err)
		}
		deadline := time.NewTimer(s.cfg.stopTimeout)
		defer deadline.Stop()
		select {
		case <-exited:
		case <-deadline.C:
			s.cfg.log.Warn("process ignored the request to stop; killing it", "database", rec.ID)
			cmd.Process.Kill()
			<-exited
		}
	}
	for {
		select {
		case <-healthy:
			healthy = nil
			s.setStatus(inst, statusRunning, "")
			inst.readyOnce.Do(func() { close(inst.ready) })
			s.cfg.log.Info("database is running", "database", rec.ID, "pid", cmd.Process.Pid)

		case err := <-exited:
			if err == nil {
				err = errors.New("exit status 0")
			}
			return fmt.Errorf("process exited: %w", err)

		case gone := <-inst.restart:
			s.setStatus(inst, statusRestarting, "")
			end()
			close(gone)
			return errRestart

		case <-inst.stop:
			end()
			return nil
		}
	}
}

// waitHealthy closes healthy once the database's gateway answers.
func (s *Supervisor) waitHealthy(ctx context.Context, rec record, healthy chan<- struct{}) {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+rec.httpAddr()+"/health", nil)
		if err != nil {
			return
		}
		if resp, err := s.health.Do(req); err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				close(healthy)
				return
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// childEnv passes the token out of sight of process listings, and keeps the
// supervisor's own secret from the children. A backup directory and a place in a
// replication group belong to one server, so the children cannot all inherit them.
// Replication is off, because REPLICAOF would let whoever has a token make this
// machine connect to any address that it can reach.
func childEnv(token string) []string {
	var env []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "SIDER_CLOUD_") && !strings.HasPrefix(kv, "SIDER_AUTH_TOKEN") &&
			!strings.HasPrefix(kv, "SIDER_BACKUP_DIR=") && !strings.HasPrefix(kv, "SIDER_REPLICA") &&
			!strings.HasPrefix(kv, "SIDER_ADVERTISE=") {
			env = append(env, kv)
		}
	}
	return append(env, "SIDER_AUTH_TOKEN="+token, "SIDER_REPLICATION=false")
}

func listening(addr string) bool {
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return false
	}
	conn.Close()
	return true
}

// openLog starts a new log at 10 MiB, keeping one old one, so that a database
// that keeps crashing cannot fill the disk.
func openLog(path string) (*os.File, error) {
	if info, err := os.Stat(path); err == nil && info.Size() > maxLogBytes {
		if err := os.Rename(path, path+".1"); err != nil {
			return nil, err
		}
	}
	return os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
}

func tail(path string, n int64) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	if info, err := f.Stat(); err == nil && info.Size() > n {
		f.Seek(-n, io.SeekEnd)
	}
	data, _ := io.ReadAll(io.LimitReader(f, n))
	return string(data)
}
