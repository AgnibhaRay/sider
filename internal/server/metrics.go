package server

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// unknownLabel stands for every unrecognised command. Client input must not
// create metric series, and it may be a mistyped token.
const unknownLabel = "UNKNOWN"

var latencyBuckets = []time.Duration{
	50 * time.Microsecond, 100 * time.Microsecond, 250 * time.Microsecond, 500 * time.Microsecond,
	time.Millisecond, 2500 * time.Microsecond, 5 * time.Millisecond, 10 * time.Millisecond,
	25 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond, 250 * time.Millisecond,
	500 * time.Millisecond, time.Second, 2500 * time.Millisecond, 5 * time.Second,
}

type commandStats struct {
	count, errors atomic.Uint64
	data          bool // reads or writes keys; counted in total_ops
}

type serverStats struct {
	commands   map[string]*commandStats // fixed after construction
	buckets    []atomic.Uint64          // one more than latencyBuckets
	latencySum atomic.Int64             // nanoseconds

	dataOps      atomic.Int64
	opsPerSec    atomic.Int64
	clients      atomic.Int64
	connections  atomic.Uint64
	rejected     atomic.Uint64
	lastReject   atomic.Int64
	stuckClients atomic.Uint64
	authFailures atomic.Uint64
	panics       atomic.Uint64
}

func newServerStats() *serverStats {
	st := &serverStats{
		commands: map[string]*commandStats{
			unknownLabel: {}, "PUT": {data: true}, "PUTEX": {data: true},
		},
		buckets: make([]atomic.Uint64, len(latencyBuckets)+1),
	}
	for name, cmd := range respCommands {
		data := cmd.flags == "readonly" || cmd.flags == "write"
		st.commands[strings.ToUpper(name)] = &commandStats{data: data}
	}
	return st
}

func (st *serverStats) label(cmd string) string {
	if st.commands[cmd] == nil {
		return unknownLabel
	}
	return cmd
}

// record counts a finished command and returns its label.
func (st *serverStats) record(cmd string, failed bool, took time.Duration) (label string) {
	c := st.commands[cmd]
	if c == nil {
		cmd = unknownLabel
		c = st.commands[cmd]
	}
	c.count.Add(1)
	if failed {
		c.errors.Add(1)
	}
	if c.data {
		st.dataOps.Add(1)
	}
	bucket, _ := slices.BinarySearch(latencyBuckets, took)
	st.buckets[bucket].Add(1)
	st.latencySum.Add(int64(took))
	return cmd
}

// sampleRate updates opsPerSec every second until ctx is done.
func (st *serverStats) sampleRate(ctx context.Context) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	last := st.dataOps.Load()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			now := st.dataOps.Load()
			st.opsPerSec.Store(now - last)
			last = now
		}
	}
}

// reject counts a connection refused by the client limit, logging at most once a
// second.
func (st *serverStats) reject(log *slog.Logger, listener string) {
	total := st.rejected.Add(1)
	now, last := time.Now().UnixNano(), st.lastReject.Load()
	if now-last > int64(time.Second) && st.lastReject.CompareAndSwap(last, now) {
		log.Warn("connection refused: too many clients (--max-clients)", "listener", listener, "refused_total", total)
	}
}

// writeMetrics renders the Prometheus text format.
func (s *Server) writeMetrics(out io.Writer) error {
	w := bufio.NewWriter(out)
	metric := func(kind, name, help string, value any) {
		fmt.Fprintf(w, "# HELP sider_%s %s\n# TYPE sider_%s %s\nsider_%s %v\n", name, help, name, kind, name, value)
	}
	gauge := func(name, help string, value any) { metric("gauge", name, help, value) }
	counter := func(name, help string, value any) { metric("counter", name, help, value) }

	st, e := s.stats, s.store.Stats()
	fmt.Fprintf(w, "# HELP sider_build_info Version and instance name.\n# TYPE sider_build_info gauge\nsider_build_info{version=%s,name=%s} 1\n",
		labelValue(s.cfg.Version), labelValue(s.cfg.Name))
	gauge("uptime_seconds", "Seconds since the server started.", int64(time.Since(s.start).Seconds()))
	readOnly := 0
	if s.store.Health() != nil {
		readOnly = 1
	}
	gauge("read_only", "1 while the engine refuses writes.", readOnly)

	gauge("memtable_entries", "Entries in the active memtable.", e.MemtableEntries)
	gauge("memtable_bytes", "Bytes in the active memtable.", e.MemtableBytes)
	gauge("immutable_memtables", "Memtables waiting to be flushed.", e.ImmutableMemtables)
	gauge("tables", "Live table files.", e.Tables)
	gauge("table_bytes", "Bytes in live table files.", e.TableBytes)
	gauge("cache_bytes", "Bytes of tables kept in memory.", e.CacheBytes)
	gauge("wal_bytes", "Bytes in the write-ahead log.", e.WALBytes)
	gauge("last_sequence", "Sequence number of the newest write.", e.LastSequence)
	counter("wal_syncs_total", "Write-ahead log fsyncs.", e.WALSyncs)
	counter("write_batches_total", "Write batches committed.", e.WriteBatches)
	counter("writes_total", "Operations written.", e.Writes)
	counter("flushes_total", "Memtables flushed to tables.", e.Flushes)
	counter("flush_failures_total", "Failed memtable flushes.", e.FlushFailures)
	counter("compactions_total", "Completed compactions.", e.Compactions)
	counter("compaction_failures_total", "Failed compactions.", e.CompactionFailures)
	gauge("unreadable_tables", "Damaged tables that compaction has to leave alone.", e.UnreadableTables)
	counter("write_failures_total", "Writes refused because of a storage failure.", e.WriteFailures)
	counter("bloom_checks_total", "Bloom filter lookups.", e.BloomChecks)
	counter("bloom_skips_total", "Table reads avoided by a Bloom filter.", e.BloomSkips)
	counter("block_reads_total", "Table blocks that lookups had to read from the disk.", e.BlockReads)
	gauge("recovered_records", "WAL records replayed at startup.", e.RecoveredRecords)
	gauge("recovery_dropped_bytes", "Bytes of damaged WAL tail set aside at startup.", e.RecoveryDropped)

	if b := s.cfg.Backups; b != nil {
		gauge("backup_last_success_timestamp_seconds", "Unix time of the last successful backup; 0 if none since the server started.", b.lastSuccess.Load())
		counter("backup_failures_total", "Failed backups.", b.failures.Load())
	}

	s.replicationMetrics(gauge, counter, func(kind, name, help string, values map[string]any) {
		fmt.Fprintf(w, "# HELP sider_%s %s\n# TYPE sider_%s %s\n", name, help, name, kind)
		for _, labels := range slices.Sorted(maps.Keys(values)) {
			fmt.Fprintf(w, "sider_%s%s %v\n", name, labels, values[labels])
		}
	})

	channels, subscriptions := s.broker.counts()
	gauge("connected_clients", "Open TCP connections.", st.clients.Load())
	counter("connections_total", "TCP connections accepted.", st.connections.Load())
	counter("connections_rejected_total", "Connections refused, or cut before authenticating, because of the client limit.", st.rejected.Load())
	counter("stuck_clients_dropped_total", "Connections closed because the client did not read its replies.", st.stuckClients.Load())
	counter("auth_failures_total", "Rejected tokens.", st.authFailures.Load())
	counter("panics_total", "Panics recovered while serving clients.", st.panics.Load())
	gauge("monitor_viewers", "Clients watching the command stream.", s.hub.viewers.Load())
	gauge("pubsub_channels", "Channels with subscribers.", channels)
	gauge("pubsub_subscriptions", "Active subscriptions.", subscriptions)
	counter("pubsub_published_total", "Messages published.", s.broker.published.Load())
	counter("pubsub_delivered_total", "Messages queued for a subscriber.", s.broker.delivered.Load())
	counter("pubsub_slow_subscribers_dropped_total", "Subscribers disconnected for falling behind.", s.broker.slowDropped.Load())
	counter("pubsub_unrepresentable_total", "Messages with a line break withheld from line-protocol subscribers.", s.broker.unrepresentable.Load())

	names := make([]string, 0, len(st.commands))
	for name := range st.commands {
		names = append(names, name)
	}
	slices.Sort(names)
	fmt.Fprint(w, "# HELP sider_commands_total Commands executed.\n# TYPE sider_commands_total counter\n")
	for _, name := range names {
		fmt.Fprintf(w, "sider_commands_total{command=\"%s\"} %d\n", name, st.commands[name].count.Load())
	}
	fmt.Fprint(w, "# HELP sider_command_errors_total Commands answered with an error.\n# TYPE sider_command_errors_total counter\n")
	for _, name := range names {
		fmt.Fprintf(w, "sider_command_errors_total{command=\"%s\"} %d\n", name, st.commands[name].errors.Load())
	}

	fmt.Fprint(w, "# HELP sider_command_duration_seconds Time to execute a command, including the fsync.\n# TYPE sider_command_duration_seconds histogram\n")
	var total uint64
	for i := range st.buckets {
		total += st.buckets[i].Load()
		le := "+Inf"
		if i < len(latencyBuckets) {
			le = strconv.FormatFloat(latencyBuckets[i].Seconds(), 'g', -1, 64)
		}
		fmt.Fprintf(w, "sider_command_duration_seconds_bucket{le=\"%s\"} %d\n", le, total)
	}
	fmt.Fprintf(w, "sider_command_duration_seconds_sum %g\nsider_command_duration_seconds_count %d\n",
		time.Duration(st.latencySum.Load()).Seconds(), total)
	return w.Flush()
}

var labelEscapes = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

func labelValue(s string) string { return `"` + labelEscapes.Replace(s) + `"` }
