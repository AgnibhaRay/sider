// Command sider-bench measures Sider, Redis or any other RESP2 server with the
// same code, so their results can be compared.
//
//	sider-bench --target sider=127.0.0.1:4000,TOKEN --target redis=127.0.0.1:6379
//
// Each client is a closed loop: it sends one batch of --pipeline commands and
// waits for all replies before the next. The keys "sider-bench:*" are written
// before the first workload, so every set replaces a value, and are deleted at
// the end. The same --seed gives the same sequence of keys. The load generator
// competes for CPU with servers on the same machine.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"time"
)

type target struct {
	name     string
	addr     string
	password string
}

func parseTarget(s string) (target, error) {
	name, rest, ok := strings.Cut(s, "=")
	if !ok || name == "" {
		return target{}, errors.New("want name=host:port[,password]")
	}
	addr, password, _ := strings.Cut(rest, ",")
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return target{}, err
	}
	if host == "" || port == "" {
		return target{}, errors.New("want name=host:port[,password]")
	}
	return target{name: name, addr: addr, password: password}, nil
}

var workloadNames = []string{"set", "get-hit", "get-miss", "mixed"}

func parseWorkloads(s string) ([]string, error) {
	names := strings.Split(s, ",")
	for i, name := range names {
		names[i] = strings.TrimSpace(name)
		if !slices.Contains(workloadNames, names[i]) {
			return nil, fmt.Errorf("unknown workload %q; choose from %s", names[i], strings.Join(workloadNames, ", "))
		}
	}
	return names, nil
}

type options struct {
	targets   []target
	workloads []string
	load      load
	json      bool
}

func parseOptions(args []string, errOut io.Writer) (options, error) {
	opts := options{}
	flags := flag.NewFlagSet("sider-bench", flag.ContinueOnError)
	flags.SetOutput(errOut)
	flags.Func("target", "server to measure, as name=host:port[,password]; repeatable, required", func(s string) error {
		t, err := parseTarget(s)
		if err != nil {
			return err
		}
		for _, other := range opts.targets {
			if other.name == t.name {
				return fmt.Errorf("target name %q is used twice", t.name)
			}
		}
		opts.targets = append(opts.targets, t)
		return nil
	})
	workloads := flags.String("workloads", strings.Join(workloadNames, ","), "comma-separated: set, get-hit, get-miss, mixed (80% get-hit, 20% set)")
	flags.IntVar(&opts.load.clients, "clients", 50, "concurrent connections")
	flags.DurationVar(&opts.load.duration, "duration", 10*time.Second, "measured time per workload")
	flags.DurationVar(&opts.load.warmup, "warmup", 2*time.Second, "unmeasured time before each workload")
	flags.IntVar(&opts.load.valueSize, "value-size", 128, "value size in bytes")
	flags.IntVar(&opts.load.keyspace, "keyspace", 100_000, "number of distinct keys")
	flags.IntVar(&opts.load.pipeline, "pipeline", 1, "commands sent per round trip")
	flags.Uint64Var(&opts.load.seed, "seed", 1, "seed for the key sequence")
	flags.BoolVar(&opts.json, "json", false, "print the results as JSON on standard output")
	if err := flags.Parse(args); err != nil {
		return opts, err
	}
	var err error
	if opts.workloads, err = parseWorkloads(*workloads); err != nil {
		return opts, err
	}
	l := opts.load
	switch {
	case flags.NArg() > 0:
		return opts, fmt.Errorf("unexpected argument %q", flags.Arg(0))
	case len(opts.targets) == 0:
		return opts, errors.New("at least one --target is required")
	case l.clients < 1 || l.pipeline < 1 || l.keyspace < 1 || l.valueSize < 1:
		return opts, errors.New("--clients, --pipeline, --keyspace and --value-size must be at least 1")
	case l.duration <= 0 || l.warmup < 0:
		return opts, errors.New("--duration must be positive and --warmup not negative")
	}
	return opts, nil
}

type latency struct {
	Min  float64 `json:"min"`
	Mean float64 `json:"mean"`
	P50  float64 `json:"p50"`
	P90  float64 `json:"p90"`
	P95  float64 `json:"p95"`
	P99  float64 `json:"p99"`
	P999 float64 `json:"p99_9"`
	Max  float64 `json:"max"`
}

type result struct {
	Target    string  `json:"target"`
	Workload  string  `json:"workload"`
	Ops       uint64  `json:"ops"`
	Errors    uint64  `json:"errors"`
	Error     string  `json:"first_error,omitempty"`
	Seconds   float64 `json:"seconds"`
	OpsPerSec float64 `json:"ops_per_sec"`
	Latency   latency `json:"latency_us"`
}

func newResult(targetName, workload string, m measurement) result {
	us := func(d time.Duration) float64 { return float64(d) / 1e3 }
	h := &m.latencies
	res := result{
		Target: targetName, Workload: workload,
		Ops: h.n, Errors: m.errors, Seconds: m.elapsed.Seconds(),
		Latency: latency{
			Min: float64(h.min) / 1e3, Mean: us(h.mean()), P50: us(h.percentile(50)), P90: us(h.percentile(90)),
			P95: us(h.percentile(95)), P99: us(h.percentile(99)), P999: us(h.percentile(99.9)), Max: float64(h.max) / 1e3,
		},
	}
	if m.firstError != nil {
		res.Error = m.firstError.Error()
	}
	if m.elapsed > 0 {
		res.OpsPerSec = float64(h.n) / m.elapsed.Seconds()
	}
	return res
}

type targetReport struct {
	Name       string            `json:"name"`
	Address    string            `json:"address"`
	Durability string            `json:"durability"`
	Settings   map[string]string `json:"settings"`
}

type report struct {
	StartedAt     time.Time      `json:"started_at"`
	Client        string         `json:"client"`
	Clients       int            `json:"clients"`
	Pipeline      int            `json:"pipeline"`
	ValueSize     int            `json:"value_size"`
	Keyspace      int            `json:"keyspace"`
	Seed          uint64         `json:"seed"`
	WarmupSeconds float64        `json:"warmup_seconds"`
	Targets       []targetReport `json:"targets"`
	Results       []result       `json:"results"`
}

var errResults = errors.New("some operations failed; the results are not valid")

// run returns errResults if any operation failed.
func run(ctx context.Context, opts options, out io.Writer) (err error) {
	l := opts.load
	rep := report{
		StartedAt: time.Now().UTC(),
		Client:    fmt.Sprintf("%s %s/%s, %d CPUs", runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU()),
		Clients:   l.clients, Pipeline: l.pipeline, ValueSize: l.valueSize, Keyspace: l.keyspace, Seed: l.seed,
		WarmupSeconds: l.warmup.Seconds(),
	}
	printf := func(format string, args ...any) {
		if !opts.json {
			fmt.Fprintf(out, format, args...)
		}
	}
	printf("%s\n%d clients, pipeline %d, %d byte values, %d keys, %v after %v of warmup, seed %d\n\n",
		rep.Client, l.clients, l.pipeline, l.valueSize, l.keyspace, l.duration, l.warmup, l.seed)

	for _, t := range opts.targets {
		c, err := dial(ctx, t)
		if err != nil {
			return fmt.Errorf("target %s: %w", t.name, err)
		}
		settings, err := readSettings(c)
		c.close()
		if err != nil {
			return fmt.Errorf("target %s: read settings: %w", t.name, err)
		}
		tr := targetReport{Name: t.name, Address: t.addr, Durability: durability(settings), Settings: settings}
		rep.Targets = append(rep.Targets, tr)
		printf("%s at %s\n  durability: %s\n", tr.Name, tr.Address, tr.Durability)

		// Also after a failure or an interrupt, which has cancelled ctx.
		defer func() {
			if cleanErr := l.clean(context.Background(), t); cleanErr != nil && err == nil {
				err = fmt.Errorf("target %s: remove the benchmark's keys: %w", t.name, cleanErr)
			}
		}()
		if err := l.fill(ctx, t); err != nil {
			return fmt.Errorf("target %s: write the initial keys: %w", t.name, err)
		}
	}

	printf("\n%-10s %-9s %12s %10s %10s %10s %10s %10s %8s\n",
		"target", "workload", "ops/s", "mean us", "p50 us", "p99 us", "p99.9 us", "max us", "errors")
	failed := false
	for _, workload := range opts.workloads {
		for _, t := range opts.targets {
			res := newResult(t.name, workload, l.measure(ctx, t, workload))
			if ctx.Err() != nil {
				return ctx.Err()
			}
			rep.Results = append(rep.Results, res)
			lat := res.Latency
			printf("%-10s %-9s %12.0f %10.1f %10.1f %10.1f %10.1f %10.1f %8d\n",
				res.Target, res.Workload, res.OpsPerSec, lat.Mean, lat.P50, lat.P99, lat.P999, lat.Max, res.Errors)
			if res.Errors > 0 {
				failed = true
				printf("  first error: %s\n", res.Error)
			}
		}
	}
	if opts.json {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		if err := enc.Encode(rep); err != nil {
			return err
		}
	}
	if failed {
		return errResults
	}
	return nil
}

func main() {
	opts, err := parseOptions(os.Args[1:], os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "sider-bench:", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, opts, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "sider-bench:", err)
		os.Exit(1)
	}
}
