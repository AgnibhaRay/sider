package main

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"sync"
	"time"
)

var (
	errNotFound = errors.New("database not found")
	errClosing  = errors.New("supervisor is shutting down")
	// The new token is in use from the moment that process ends.
	errOldProcess = errors.New("the new token is saved, but a process this supervisor did not start still serves the database's port with the old one; stop that process")
	errQuota      = errors.New("database limit reached for this owner")
	errBadName    = errors.New("name and region must be 1 to 63 letters, digits, '.', '_' or '-', starting with a letter or digit")
)

const (
	statusStarting   = "starting"
	statusRunning    = "running"
	statusRestarting = "restarting" // exited unexpectedly; waiting to start again
	statusStopped    = "stopped"
	statusDeleting   = "deleting"
)

const portSearchRange = 500

type config struct {
	registryPath  string
	dataDir       string
	siderBin      string
	publicHost    string // advertised in connection strings
	tcpBind       string // address children listen on for clients
	startTCPPort  int
	startHTTPPort int
	maxPerOwner   int // 0 = no limit

	startTimeout time.Duration // for a new database to become healthy
	stopTimeout  time.Duration // from SIGTERM to SIGKILL
	minBackoff   time.Duration
	maxBackoff   time.Duration
	stableAfter  time.Duration // uptime after which the backoff starts over

	log *slog.Logger
}

// Supervisor owns the databases and their processes.
type Supervisor struct {
	cfg    config
	health *http.Client

	mu        sync.Mutex // guards everything below, and the instances' state
	databases map[string]*instance
	closed    bool
}

// instance is one database. token, deleting, status and lastError are guarded by
// Supervisor.mu; rec never changes, and its Token and Deleting are only used on
// disk.
type instance struct {
	rec       record
	token     string
	deleting  bool
	status    string
	lastError string

	stopOnce  sync.Once
	stop      chan struct{}   // closed to ask the process to end for good
	restart   chan chan error // what is sent is closed when the old process is gone, or gets an error
	done      chan struct{}   // closed once it has, and will not be started again
	readyOnce sync.Once
	ready     chan struct{} // closed when first healthy
	failed    chan error    // receives the first unexpected exit
	removing  sync.Mutex    // serialises removal
}

func newInstance(rec record) *instance {
	return &instance{
		rec:      rec,
		token:    rec.Token,
		deleting: rec.Deleting,
		status:   statusStarting,
		stop:     make(chan struct{}),
		restart:  make(chan chan error),
		done:     make(chan struct{}),
		ready:    make(chan struct{}),
		failed:   make(chan error, 1),
	}
}

func (i *instance) requestStop() { i.stopOnce.Do(func() { close(i.stop) }) }

// Database is a copy of a database's state for callers.
type Database struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	Owner         string    `json:"owner,omitempty"`
	Region        string    `json:"region"`
	TCPPort       int       `json:"tcp_port"`
	HTTPPort      int       `json:"http_port"`
	Token         string    `json:"token"`
	Status        string    `json:"status"`
	LastError     string    `json:"last_error,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
	ConnectionURI string    `json:"connection_uri"`
	// HTTPEndpoint is on the supervisor's loopback interface. Other machines
	// use the supervisor's own /api/databases/{id}/ endpoints instead.
	HTTPEndpoint string `json:"http_endpoint"`
}

func (s *Supervisor) viewLocked(i *instance) Database {
	status := i.status
	if i.deleting {
		status = statusDeleting
	}
	return Database{
		ID:            i.rec.ID,
		Name:          i.rec.Name,
		Owner:         i.rec.Owner,
		Region:        i.rec.Region,
		TCPPort:       i.rec.TCPPort,
		HTTPPort:      i.rec.HTTPPort,
		Token:         i.token,
		Status:        status,
		LastError:     i.lastError,
		CreatedAt:     i.rec.CreatedAt,
		ConnectionURI: "sider://default:" + i.token + "@" + net.JoinHostPort(s.cfg.publicHost, strconv.Itoa(i.rec.TCPPort)),
		HTTPEndpoint:  "http://" + i.rec.httpAddr(),
	}
}

func (r record) httpAddr() string { return net.JoinHostPort("127.0.0.1", strconv.Itoa(r.HTTPPort)) }

// scope limits an operation to one owner's databases. The zero value covers
// all of them.
type scope struct {
	limited bool
	owner   string
}

func (sc scope) allows(r record) bool { return !sc.limited || sc.owner == r.Owner }

// newSupervisor loads the registry and starts every database in it.
func newSupervisor(cfg config) (*Supervisor, error) {
	records, err := loadRegistry(cfg.registryPath)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.dataDir, 0o700); err != nil {
		return nil, err
	}
	warnUnregistered(cfg, records)

	s := &Supervisor{
		cfg:       cfg,
		health:    &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}},
		databases: make(map[string]*instance),
	}
	s.mu.Lock() // the goroutines started here use the map being filled
	defer s.mu.Unlock()
	for id, rec := range records {
		inst := newInstance(rec)
		s.databases[id] = inst
		if !rec.Deleting {
			go s.supervise(inst)
			continue
		}
		inst.requestStop()
		close(inst.done)
		go func() {
			if err := s.remove(inst); err != nil {
				cfg.log.Error("could not finish an interrupted deletion", "database", id, "error", err)
			}
		}()
	}
	return s, nil
}

// warnUnregistered makes a lost registry visible instead of silent.
func warnUnregistered(cfg config, records map[string]record) {
	entries, err := os.ReadDir(cfg.dataDir)
	if err != nil {
		cfg.log.Warn("could not read the data directory", "error", err)
		return
	}
	for _, e := range entries {
		if _, known := records[e.Name()]; !known && e.IsDir() && idPattern.MatchString(e.Name()) {
			cfg.log.Warn("directory holds a database that is not in the registry", "path", filepath.Join(cfg.dataDir, e.Name()))
		}
	}
}

func (s *Supervisor) saveLocked() error {
	records := make(map[string]record, len(s.databases))
	for id, inst := range s.databases {
		rec := inst.rec
		rec.Token, rec.Deleting = inst.token, inst.deleting
		records[id] = rec
	}
	if err := saveRegistry(s.cfg.registryPath, records); err != nil {
		return fmt.Errorf("save registry: %w", err)
	}
	return nil
}

func randomHex(n int) string {
	b := make([]byte, n)
	rand.Read(b) // never fails; the runtime aborts instead
	return hex.EncodeToString(b)
}

func newToken() string { return "sdr_live_" + randomHex(16) }

var namePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`)

// Create registers a database, starts it and waits until it is healthy. If it
// does not get there, everything is undone.
func (s *Supervisor) Create(name, region, owner string) (Database, error) {
	if name == "" {
		name = "sider-" + randomHex(3)
	}
	if region == "" {
		region = "ind-tbn-1"
	}
	if !namePattern.MatchString(name) || !namePattern.MatchString(region) {
		return Database{}, errBadName
	}

	inst, err := s.register(name, region, owner)
	if err != nil {
		return Database{}, err
	}
	go s.supervise(inst)

	timeout := time.NewTimer(s.cfg.startTimeout)
	defer timeout.Stop()
	select {
	case <-inst.ready:
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.viewLocked(inst), nil
	case err = <-inst.failed:
	case <-inst.done:
		err = errors.New("stopped while starting")
	case <-timeout.C:
		err = fmt.Errorf("not healthy after %v", s.cfg.startTimeout)
	}
	// The log goes with the directory, so keep its end.
	s.cfg.log.Error("new database did not start", "database", inst.rec.ID, "error", err,
		"output", tail(inst.logPath(), 2048))
	if removeErr := s.remove(inst); removeErr != nil {
		s.cfg.log.Error("could not remove a database that did not start", "database", inst.rec.ID, "error", removeErr)
	}
	return Database{}, fmt.Errorf("database did not start: %w", err)
}

// register reserves an id and ports and persists them before any process
// exists, so a crash cannot leave a database nobody knows about.
func (s *Supervisor) register(name, region, owner string) (*instance, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, errClosing
	}
	if owner != "" && s.cfg.maxPerOwner > 0 {
		owned := 0
		for _, inst := range s.databases {
			if inst.rec.Owner == owner {
				owned++
			}
		}
		if owned >= s.cfg.maxPerOwner {
			return nil, errQuota
		}
	}
	tcpPort, httpPort, err := s.freePortsLocked()
	if err != nil {
		return nil, err
	}

	var id, dir string
	for {
		id = "sdr-db-" + randomHex(4)
		dir = filepath.Join(s.cfg.dataDir, id)
		if s.databases[id] != nil {
			continue
		}
		if _, err := os.Lstat(dir); os.IsNotExist(err) {
			break
		} else if err != nil {
			return nil, err
		}
	}
	inst := newInstance(record{
		ID:        id,
		Name:      name,
		Owner:     owner,
		Region:    region,
		TCPPort:   tcpPort,
		HTTPPort:  httpPort,
		Token:     newToken(),
		DataDir:   filepath.Join(dir, "data"),
		WALPath:   filepath.Join(dir, "sider.wal"),
		CreatedAt: time.Now().UTC(),
	})
	s.databases[id] = inst
	if err := s.saveLocked(); err != nil {
		delete(s.databases, id)
		return nil, err
	}
	return inst, nil
}

func (s *Supervisor) freePortsLocked() (tcpPort, httpPort int, err error) {
	used := make(map[int]bool)
	for _, inst := range s.databases {
		used[inst.rec.TCPPort] = true
		used[inst.rec.HTTPPort] = true
	}
	free := func(host string, port int) bool {
		return port <= 65535 && !used[port] && canListen(host, port)
	}
	for i := 0; i < portSearchRange; i++ {
		tcpPort, httpPort = s.cfg.startTCPPort+i, s.cfg.startHTTPPort+i
		if tcpPort != httpPort && free(s.cfg.tcpBind, tcpPort) && free("127.0.0.1", httpPort) {
			return tcpPort, httpPort, nil
		}
	}
	return 0, 0, fmt.Errorf("no free ports in the %d after %d and %d", portSearchRange, s.cfg.startTCPPort, s.cfg.startHTTPPort)
}

func canListen(host string, port int) bool {
	ln, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(port)))
	if err != nil {
		return false
	}
	ln.Close()
	return true
}

// List returns the databases in scope, ordered by port.
func (s *Supervisor) List(sc scope) []Database {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := make([]Database, 0, len(s.databases))
	for _, inst := range s.databases {
		if sc.allows(inst.rec) {
			list = append(list, s.viewLocked(inst))
		}
	}
	sort.Slice(list, func(i, j int) bool { return list[i].TCPPort < list[j].TCPPort })
	return list
}

// Get reports errNotFound for databases outside the scope too, so that it does
// not reveal that they exist.
func (s *Supervisor) Get(id string, sc scope) (Database, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	inst := s.databases[id]
	if inst == nil || !sc.allows(inst.rec) {
		return Database{}, errNotFound
	}
	return s.viewLocked(inst), nil
}

// RotateToken gives a database a new token and restarts it. When it returns
// without an error the old token no longer works.
func (s *Supervisor) RotateToken(id string, sc scope) (Database, error) {
	s.mu.Lock()
	inst := s.databases[id]
	if inst == nil || !sc.allows(inst.rec) || inst.deleting {
		s.mu.Unlock()
		return Database{}, errNotFound
	}
	if s.closed {
		s.mu.Unlock()
		return Database{}, errClosing
	}
	old := inst.token
	inst.token = newToken()
	if err := s.saveLocked(); err != nil {
		inst.token = old
		s.mu.Unlock()
		return Database{}, err
	}
	s.mu.Unlock()

	gone := make(chan error, 1)
	select {
	case inst.restart <- gone:
		if err := <-gone; err != nil {
			s.cfg.log.Error("database has a new token, but the old one still works", "database", id, "error", err)
			return Database{}, err
		}
	case <-inst.done: // being deleted or shut down
	}
	s.cfg.log.Info("database has a new token", "database", id)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.viewLocked(inst), nil
}

// Delete stops a database and removes its files. It may be repeated after an
// error.
func (s *Supervisor) Delete(id string, sc scope) error {
	s.mu.Lock()
	inst := s.databases[id]
	if inst == nil || !sc.allows(inst.rec) {
		s.mu.Unlock()
		return errNotFound
	}
	s.mu.Unlock()
	return s.remove(inst)
}

func (s *Supervisor) remove(inst *instance) error {
	inst.removing.Lock()
	defer inst.removing.Unlock()
	id := inst.rec.ID

	s.mu.Lock()
	if s.databases[id] != inst {
		s.mu.Unlock()
		return nil // a concurrent call removed it
	}
	if !inst.deleting {
		inst.deleting = true
		if err := s.saveLocked(); err != nil {
			inst.deleting = false
			s.mu.Unlock()
			return err
		}
	}
	s.mu.Unlock()

	inst.requestStop()
	<-inst.done
	err := func() error {
		// Our child has exited. Anything still answering was left by a
		// supervisor that was killed, and is using the files.
		if listening(inst.rec.httpAddr()) {
			return fmt.Errorf("another process is still serving port %d; its files were kept", inst.rec.HTTPPort)
		}
		return os.RemoveAll(inst.rec.dir())
	}()

	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		inst.lastError = err.Error()
		return err
	}
	delete(s.databases, id)
	if err := s.saveLocked(); err != nil {
		s.databases[id] = inst
		inst.lastError = err.Error()
		return err
	}
	s.cfg.log.Info("database deleted", "database", id)
	return nil
}

// Close stops every database and returns when all their processes have exited.
func (s *Supervisor) Close() {
	s.mu.Lock()
	s.closed = true
	instances := make([]*instance, 0, len(s.databases))
	for _, inst := range s.databases {
		instances = append(instances, inst)
	}
	s.mu.Unlock()
	for _, inst := range instances {
		inst.requestStop()
	}
	for _, inst := range instances {
		<-inst.done
	}
}
