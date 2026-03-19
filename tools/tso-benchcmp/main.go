// Copyright 2026 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/tsopb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/tempurl"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

const (
	defaultClusterID = uint64(0x5A17C1D2)
	defaultSampleNth = uint64(1024)
)

type benchmarkOptions struct {
	goBinary   string
	rustBinary string
	output     string

	rounds    int
	warmup    time.Duration
	duration  time.Duration
	workers   []int
	sampleNth uint64
	clusterID uint64
}

type benchmarkReport struct {
	GeneratedAt time.Time          `json:"generated_at"`
	Host        hostInfo           `json:"host"`
	Parameters  reportParameters   `json:"parameters"`
	Binaries    map[string]string  `json:"binaries"`
	Runs        []benchmarkRun     `json:"runs"`
	Summaries   []benchmarkSummary `json:"summaries"`
}

type hostInfo struct {
	Hostname  string `json:"hostname"`
	GoOS      string `json:"go_os"`
	GoArch    string `json:"go_arch"`
	CPUs      int    `json:"cpus"`
	GoVersion string `json:"go_version"`
}

type reportParameters struct {
	Rounds    int           `json:"rounds"`
	Warmup    time.Duration `json:"warmup"`
	Duration  time.Duration `json:"duration"`
	Workers   []int         `json:"workers"`
	SampleNth uint64        `json:"sample_nth"`
	ClusterID uint64        `json:"cluster_id"`
}

type benchmarkRun struct {
	Implementation string          `json:"implementation"`
	Round          int             `json:"round"`
	Workers        int             `json:"workers"`
	StartedAt      time.Time       `json:"started_at"`
	Stats          benchmarkResult `json:"stats"`
}

type benchmarkResult struct {
	Requests       uint64        `json:"requests"`
	Duration       time.Duration `json:"duration"`
	QPS            float64       `json:"qps"`
	AverageLatency float64       `json:"average_latency_ms"`
	P50Latency     float64       `json:"p50_latency_ms"`
	P95Latency     float64       `json:"p95_latency_ms"`
	P99Latency     float64       `json:"p99_latency_ms"`
	MaxLatency     float64       `json:"max_latency_ms"`
	Samples        int           `json:"samples"`
	Over1ms        uint64        `json:"over_1ms"`
	Over2ms        uint64        `json:"over_2ms"`
	Over5ms        uint64        `json:"over_5ms"`
	Over10ms       uint64        `json:"over_10ms"`
	Over20ms       uint64        `json:"over_20ms"`
}

type benchmarkSummary struct {
	Implementation string            `json:"implementation"`
	Workers        int               `json:"workers"`
	Runs           int               `json:"runs"`
	QPS            summaryStatistics `json:"qps"`
	P95Latency     summaryStatistics `json:"p95_latency_ms"`
	P99Latency     summaryStatistics `json:"p99_latency_ms"`
	MaxLatency     summaryStatistics `json:"max_latency_ms"`
}

type summaryStatistics struct {
	Mean float64 `json:"mean"`
	Min  float64 `json:"min"`
	Max  float64 `json:"max"`
}

type implementationSpec struct {
	name   string
	binary string
}

type workerResult struct {
	requests       uint64
	totalLatencyNs uint64
	maxLatencyNs   uint64
	over1ms        uint64
	over2ms        uint64
	over5ms        uint64
	over10ms       uint64
	over20ms       uint64
	samples        []int64
	err            error
}

type serviceProcess struct {
	name   string
	addr   string
	cmd    *exec.Cmd
	cancel context.CancelFunc
	logs   *lockedBuffer
	waitCh chan error
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func main() {
	opts, err := parseFlags()
	if err != nil {
		exitf("%v", err)
	}
	if err := ensureBinaries(opts); err != nil {
		exitf("%v", err)
	}

	report := benchmarkReport{
		GeneratedAt: time.Now(),
		Host:        collectHostInfo(),
		Parameters: reportParameters{
			Rounds:    opts.rounds,
			Warmup:    opts.warmup,
			Duration:  opts.duration,
			Workers:   append([]int(nil), opts.workers...),
			SampleNth: opts.sampleNth,
			ClusterID: opts.clusterID,
		},
		Binaries: map[string]string{
			"go":   versionString(opts.goBinary, "-V"),
			"rust": versionString(opts.rustBinary, "--version"),
		},
	}

	implementations := []implementationSpec{
		{name: "go", binary: opts.goBinary},
		{name: "rust", binary: opts.rustBinary},
	}

	for _, workers := range opts.workers {
		for round := 1; round <= opts.rounds; round++ {
			order := implementations
			if round%2 == 0 {
				order = []implementationSpec{implementations[1], implementations[0]}
			}
			for _, impl := range order {
				fmt.Printf(
					"benchmarking implementation=%s workers=%d round=%d/%d\n",
					impl.name,
					workers,
					round,
					opts.rounds,
				)
				startedAt := time.Now()
				stats, err := runSingleBenchmark(context.Background(), opts, impl, workers)
				if err != nil {
					exitf("benchmark %s workers=%d round=%d failed: %v", impl.name, workers, round, err)
				}
				report.Runs = append(report.Runs, benchmarkRun{
					Implementation: impl.name,
					Round:          round,
					Workers:        workers,
					StartedAt:      startedAt,
					Stats:          stats,
				})
				fmt.Printf(
					"result implementation=%s workers=%d round=%d qps=%.2f avg=%.3fms p95=%.3fms p99=%.3fms max=%.3fms\n",
					impl.name,
					workers,
					round,
					stats.QPS,
					stats.AverageLatency,
					stats.P95Latency,
					stats.P99Latency,
					stats.MaxLatency,
				)
			}
		}
	}

	report.Summaries = summarizeRuns(report.Runs)
	output, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		exitf("marshal report failed: %v", err)
	}
	if err := os.WriteFile(opts.output, output, 0o644); err != nil {
		exitf("write %s failed: %v", opts.output, err)
	}
	fmt.Printf("wrote benchmark results to %s\n", opts.output)
}

func parseFlags() (*benchmarkOptions, error) {
	var (
		goBinary   = flag.String("go-binary", filepath.FromSlash("./bin/pd-server"), "path to the Go pd-server binary")
		rustBinary = flag.String("rust-binary", filepath.FromSlash("./tso-server-rs/target/release/tso-server-rs"), "path to the Rust tso-server-rs binary")
		output     = flag.String("output", filepath.FromSlash("./tso-microservice-benchmark-results.json"), "output json path")
		rounds     = flag.Int("rounds", 3, "benchmark rounds per worker level")
		warmup     = flag.Duration("warmup", 3*time.Second, "warmup duration per run")
		duration   = flag.Duration("duration", 10*time.Second, "measurement duration per run")
		workers    = flag.String("workers", "64,256,1024", "comma-separated worker counts")
		sampleNth  = flag.Uint64("sample-nth", defaultSampleNth, "record one latency sample per N requests")
		clusterID  = flag.Uint64("cluster-id", defaultClusterID, "cluster id written into etcd before startup")
	)
	flag.Parse()

	workerList, err := parseWorkers(*workers)
	if err != nil {
		return nil, err
	}
	if *rounds <= 0 {
		return nil, errors.New("rounds must be positive")
	}
	if *duration <= 0 {
		return nil, errors.New("duration must be positive")
	}
	if *warmup < 0 {
		return nil, errors.New("warmup must be non-negative")
	}
	if *sampleNth == 0 {
		return nil, errors.New("sample-nth must be positive")
	}
	return &benchmarkOptions{
		goBinary:   *goBinary,
		rustBinary: *rustBinary,
		output:     *output,
		rounds:     *rounds,
		warmup:     *warmup,
		duration:   *duration,
		workers:    workerList,
		sampleNth:  *sampleNth,
		clusterID:  *clusterID,
	}, nil
}

func parseWorkers(raw string) ([]int, error) {
	parts := strings.Split(raw, ",")
	workers := make([]int, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		value, err := strconv.Atoi(part)
		if err != nil {
			return nil, fmt.Errorf("invalid worker count %q: %w", part, err)
		}
		if value <= 0 {
			return nil, fmt.Errorf("worker count must be positive: %d", value)
		}
		workers = append(workers, value)
	}
	if len(workers) == 0 {
		return nil, errors.New("workers must not be empty")
	}
	return workers, nil
}

func ensureBinaries(opts *benchmarkOptions) error {
	for _, path := range []string{opts.goBinary, opts.rustBinary} {
		info, err := os.Stat(path)
		if err != nil {
			return fmt.Errorf("stat %s failed: %w", path, err)
		}
		if info.IsDir() {
			return fmt.Errorf("%s is a directory", path)
		}
	}
	return nil
}

func collectHostInfo() hostInfo {
	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown"
	}
	return hostInfo{
		Hostname:  hostname,
		GoOS:      runtime.GOOS,
		GoArch:    runtime.GOARCH,
		CPUs:      runtime.NumCPU(),
		GoVersion: runtime.Version(),
	}
}

func versionString(binary string, arg string) string {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, binary, arg)
	output, err := cmd.CombinedOutput()
	text := strings.TrimSpace(string(output))
	if err != nil {
		if text == "" {
			return err.Error()
		}
		return fmt.Sprintf("%s (%v)", text, err)
	}
	return text
}

func runSingleBenchmark(
	ctx context.Context,
	opts *benchmarkOptions,
	impl implementationSpec,
	workers int,
) (benchmarkResult, error) {
	backend, cleanupBackend, err := startEmbeddedEtcd(ctx, opts.clusterID)
	if err != nil {
		return benchmarkResult{}, err
	}
	defer cleanupBackend()

	addr := tempurl.Alloc()
	service, err := startService(ctx, impl, backend.endpoint, addr)
	if err != nil {
		return benchmarkResult{}, err
	}
	defer service.stop()

	if err := service.waitReady(20 * time.Second); err != nil {
		return benchmarkResult{}, err
	}
	if err := waitForTSOReady(ctx, addr, opts.clusterID, 20*time.Second); err != nil {
		return benchmarkResult{}, err
	}
	if opts.warmup > 0 {
		if _, err := runPhase(ctx, addr, opts.clusterID, workers, opts.warmup, opts.sampleNth, false); err != nil {
			return benchmarkResult{}, err
		}
	}
	return runPhase(ctx, addr, opts.clusterID, workers, opts.duration, opts.sampleNth, true)
}

type backendHandle struct {
	etcd     *embed.Etcd
	client   *clientv3.Client
	tempDir  string
	endpoint string
}

func startEmbeddedEtcd(ctx context.Context, clusterID uint64) (*backendHandle, func(), error) {
	tempDir, err := os.MkdirTemp("", "pd-tso-bench-etcd-*")
	if err != nil {
		return nil, nil, err
	}

	cfg := etcdutil.NewTestEtcdConfig()
	cfg.Dir = tempDir
	cfg.LogOutputs = []string{filepath.Join(tempDir, "etcd.log")}
	etcd, err := embed.StartEtcd(cfg)
	if err != nil {
		_ = os.RemoveAll(tempDir)
		return nil, nil, err
	}

	select {
	case <-etcd.Server.ReadyNotify():
	case <-ctx.Done():
		etcd.Close()
		_ = os.RemoveAll(tempDir)
		return nil, nil, ctx.Err()
	case <-time.After(20 * time.Second):
		etcd.Close()
		_ = os.RemoveAll(tempDir)
		return nil, nil, errors.New("timed out waiting for embedded etcd")
	}

	client, err := etcdutil.CreateEtcdClient(nil, cfg.ListenClientUrls, etcdutil.TestEtcdClientPurpose, true)
	if err != nil {
		etcd.Close()
		_ = os.RemoveAll(tempDir)
		return nil, nil, err
	}

	putCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := client.Put(putCtx, keypath.ClusterIDPath, string(typeutil.Uint64ToBytes(clusterID))); err != nil {
		client.Close()
		etcd.Close()
		_ = os.RemoveAll(tempDir)
		return nil, nil, err
	}

	handle := &backendHandle{
		etcd:     etcd,
		client:   client,
		tempDir:  tempDir,
		endpoint: cfg.ListenClientUrls[0].String(),
	}
	cleanup := func() {
		client.Close()
		etcd.Close()
		_ = os.RemoveAll(tempDir)
	}
	return handle, cleanup, nil
}

func startService(
	ctx context.Context,
	impl implementationSpec,
	backendEndpoint string,
	addr string,
) (*serviceProcess, error) {
	serviceCtx, cancel := context.WithCancel(ctx)
	logs := &lockedBuffer{}

	var args []string
	switch impl.name {
	case "go":
		args = []string{
			"services",
			"tso",
			"--name", "tso-go-bench",
			"--backend-endpoints", backendEndpoint,
			"--listen-addr", addr,
			"--advertise-listen-addr", addr,
			"--log-level", "error",
		}
	case "rust":
		args = []string{
			"--name", "tso-rust-bench",
			"--backend-endpoints", backendEndpoint,
			"--listen-addr", addr,
			"--advertise-listen-addr", addr,
			"--log-level", "error",
		}
	default:
		cancel()
		return nil, fmt.Errorf("unknown implementation %s", impl.name)
	}

	cmd := exec.CommandContext(serviceCtx, impl.binary, args...)
	cmd.Stdout = logs
	cmd.Stderr = logs
	if err := cmd.Start(); err != nil {
		cancel()
		return nil, err
	}

	return &serviceProcess{
		name:   impl.name,
		addr:   addr,
		cmd:    cmd,
		cancel: cancel,
		logs:   logs,
		waitCh: make(chan error, 1),
	}, nil
}

func (s *serviceProcess) waitReady(timeout time.Duration) error {
	go func() {
		s.waitCh <- s.cmd.Wait()
	}()
	client := http.Client{Timeout: time.Second}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		select {
		case err := <-s.waitCh:
			if err == nil {
				return fmt.Errorf("%s service exited early:\n%s", s.name, s.logs.String())
			}
			return fmt.Errorf("%s service exited early: %w\n%s", s.name, err, s.logs.String())
		default:
		}
		resp, err := client.Get(s.addr + "/status")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("%s service did not become ready:\n%s", s.name, s.logs.String())
}

func (s *serviceProcess) stop() {
	s.cancel()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-s.waitCh:
	case <-timer.C:
		if s.cmd.Process != nil {
			_ = s.cmd.Process.Kill()
		}
		<-s.waitCh
	}
}

func runPhase(
	ctx context.Context,
	addr string,
	clusterID uint64,
	workers int,
	duration time.Duration,
	sampleNth uint64,
	collect bool,
) (benchmarkResult, error) {
	connections := workers
	if connections > 16 {
		connections = 16
	}
	connCtx, cancelConn := context.WithTimeout(ctx, 10*time.Second)
	defer cancelConn()

	grpcConns := make([]*grpc.ClientConn, 0, connections)
	for range connections {
		conn, err := grpc.DialContext(
			connCtx,
			grpcTarget(addr),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithBlock(),
		)
		if err != nil {
			for _, c := range grpcConns {
				_ = c.Close()
			}
			return benchmarkResult{}, err
		}
		grpcConns = append(grpcConns, conn)
	}
	defer func() {
		for _, conn := range grpcConns {
			_ = conn.Close()
		}
	}()

	phaseCtx, cancelPhase := context.WithCancel(ctx)
	defer cancelPhase()

	startCh := make(chan struct{})
	readyCh := make(chan struct{}, workers)
	resultsCh := make(chan workerResult, workers)
	errCh := make(chan error, 1)

	var wg sync.WaitGroup
	wg.Add(workers)
	for workerID := 0; workerID < workers; workerID++ {
		conn := grpcConns[workerID%len(grpcConns)]
		go func(workerID int, conn *grpc.ClientConn) {
			defer wg.Done()
			resultsCh <- runWorker(phaseCtx, conn, clusterID, sampleNth, workerID, collect, startCh, readyCh, errCh)
		}(workerID, conn)
	}

	for i := 0; i < workers; i++ {
		select {
		case <-readyCh:
		case err := <-errCh:
			cancelPhase()
			wg.Wait()
			close(resultsCh)
			return benchmarkResult{}, err
		case <-ctx.Done():
			cancelPhase()
			wg.Wait()
			close(resultsCh)
			return benchmarkResult{}, ctx.Err()
		}
	}

	startedAt := time.Now()
	close(startCh)

	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-timer.C:
	case err := <-errCh:
		cancelPhase()
		wg.Wait()
		close(resultsCh)
		return benchmarkResult{}, err
	case <-ctx.Done():
		cancelPhase()
		wg.Wait()
		close(resultsCh)
		return benchmarkResult{}, ctx.Err()
	}
	cancelPhase()

	wg.Wait()
	close(resultsCh)
	measuredDuration := time.Since(startedAt)

	var (
		requests       uint64
		totalLatencyNs uint64
		maxLatencyNs   uint64
		over1ms        uint64
		over2ms        uint64
		over5ms        uint64
		over10ms       uint64
		over20ms       uint64
		samples        []int64
	)
	for result := range resultsCh {
		if result.err != nil {
			return benchmarkResult{}, result.err
		}
		requests += result.requests
		totalLatencyNs += result.totalLatencyNs
		if result.maxLatencyNs > maxLatencyNs {
			maxLatencyNs = result.maxLatencyNs
		}
		over1ms += result.over1ms
		over2ms += result.over2ms
		over5ms += result.over5ms
		over10ms += result.over10ms
		over20ms += result.over20ms
		samples = append(samples, result.samples...)
	}

	sort.Slice(samples, func(i, j int) bool {
		return samples[i] < samples[j]
	})

	result := benchmarkResult{
		Requests: requests,
		Duration: measuredDuration,
		Samples:  len(samples),
		Over1ms:  over1ms,
		Over2ms:  over2ms,
		Over5ms:  over5ms,
		Over10ms: over10ms,
		Over20ms: over20ms,
	}
	if requests > 0 {
		result.QPS = float64(requests) / measuredDuration.Seconds()
		result.AverageLatency = nsToMS(float64(totalLatencyNs) / float64(requests))
		result.MaxLatency = nsToMS(float64(maxLatencyNs))
	}
	if len(samples) > 0 {
		result.P50Latency = nsToMS(float64(percentile(samples, 0.50)))
		result.P95Latency = nsToMS(float64(percentile(samples, 0.95)))
		result.P99Latency = nsToMS(float64(percentile(samples, 0.99)))
	}
	return result, nil
}

func runWorker(
	ctx context.Context,
	conn *grpc.ClientConn,
	clusterID uint64,
	sampleNth uint64,
	workerID int,
	collect bool,
	startCh <-chan struct{},
	readyCh chan<- struct{},
	errCh chan<- error,
) workerResult {
	client := tsopb.NewTSOClient(conn)
	stream, err := client.Tso(ctx)
	if err != nil {
		sendErr(errCh, err)
		return workerResult{err: err}
	}
	defer stream.CloseSend()

	req := &tsopb.TsoRequest{
		Header: &tsopb.RequestHeader{
			ClusterId:       clusterID,
			KeyspaceId:      0,
			KeyspaceGroupId: 0,
		},
		Count: 1,
	}

	select {
	case readyCh <- struct{}{}:
	case <-ctx.Done():
		return workerResult{}
	}
	select {
	case <-startCh:
	case <-ctx.Done():
		return workerResult{}
	}

	var result workerResult
	result.samples = make([]int64, 0, 64)
	for {
		select {
		case <-ctx.Done():
			return result
		default:
		}

		start := time.Now()
		if err := stream.Send(req); err != nil {
			if ctx.Err() != nil {
				return result
			}
			sendErr(errCh, err)
			result.err = err
			return result
		}
		resp, err := stream.Recv()
		if err != nil {
			if ctx.Err() != nil {
				return result
			}
			sendErr(errCh, err)
			result.err = err
			return result
		}
		if headerErr := resp.GetHeader().GetError(); headerErr != nil {
			err = fmt.Errorf("worker %d tso error: %s", workerID, headerErr.GetMessage())
			sendErr(errCh, err)
			result.err = err
			return result
		}

		_ = extractTS(resp.GetTimestamp())
		if !collect {
			continue
		}

		latencyNs := uint64(time.Since(start).Nanoseconds())
		result.requests++
		result.totalLatencyNs += latencyNs
		if latencyNs > result.maxLatencyNs {
			result.maxLatencyNs = latencyNs
		}
		switch {
		case latencyNs > uint64((20 * time.Millisecond).Nanoseconds()):
			result.over20ms++
			result.over10ms++
			result.over5ms++
			result.over2ms++
			result.over1ms++
		case latencyNs > uint64((10 * time.Millisecond).Nanoseconds()):
			result.over10ms++
			result.over5ms++
			result.over2ms++
			result.over1ms++
		case latencyNs > uint64((5 * time.Millisecond).Nanoseconds()):
			result.over5ms++
			result.over2ms++
			result.over1ms++
		case latencyNs > uint64((2 * time.Millisecond).Nanoseconds()):
			result.over2ms++
			result.over1ms++
		case latencyNs > uint64((1 * time.Millisecond).Nanoseconds()):
			result.over1ms++
		}
		if result.requests%sampleNth == 0 {
			result.samples = append(result.samples, int64(latencyNs))
		}
	}
}

func extractTS(ts *pdpb.Timestamp) uint64 {
	if ts == nil {
		return 0
	}
	return uint64(ts.GetPhysical())<<18 | uint64(ts.GetLogical())
}

func grpcTarget(addr string) string {
	addr = strings.TrimPrefix(addr, "http://")
	addr = strings.TrimPrefix(addr, "https://")
	return addr
}

func waitForTSOReady(ctx context.Context, addr string, clusterID uint64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		err := probeTSO(ctx, addr, clusterID)
		if err == nil {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("tso service did not become ready for requests at %s", addr)
}

func probeTSO(ctx context.Context, addr string, clusterID uint64) error {
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	conn, err := grpc.DialContext(
		probeCtx,
		grpcTarget(addr),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return err
	}
	defer conn.Close()

	stream, err := tsopb.NewTSOClient(conn).Tso(probeCtx)
	if err != nil {
		return err
	}
	defer stream.CloseSend()

	if err := stream.Send(&tsopb.TsoRequest{
		Header: &tsopb.RequestHeader{
			ClusterId:       clusterID,
			KeyspaceId:      0,
			KeyspaceGroupId: 0,
		},
		Count: 1,
	}); err != nil {
		return err
	}
	resp, err := stream.Recv()
	if err != nil {
		return err
	}
	if headerErr := resp.GetHeader().GetError(); headerErr != nil {
		return fmt.Errorf("%s", headerErr.GetMessage())
	}
	return nil
}

func sendErr(errCh chan<- error, err error) {
	select {
	case errCh <- err:
	default:
	}
}

func percentile(values []int64, p float64) int64 {
	if len(values) == 0 {
		return 0
	}
	index := int(math.Ceil(p*float64(len(values)))) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(values) {
		index = len(values) - 1
	}
	return values[index]
}

func nsToMS(value float64) float64 {
	return value / float64(time.Millisecond)
}

func summarizeRuns(runs []benchmarkRun) []benchmarkSummary {
	type key struct {
		implementation string
		workers        int
	}
	grouped := make(map[key][]benchmarkRun)
	for _, run := range runs {
		k := key{implementation: run.Implementation, workers: run.Workers}
		grouped[k] = append(grouped[k], run)
	}

	keys := make([]key, 0, len(grouped))
	for k := range grouped {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].workers == keys[j].workers {
			return keys[i].implementation < keys[j].implementation
		}
		return keys[i].workers < keys[j].workers
	})

	summaries := make([]benchmarkSummary, 0, len(keys))
	for _, k := range keys {
		runs := grouped[k]
		qpsValues := make([]float64, 0, len(runs))
		p95Values := make([]float64, 0, len(runs))
		p99Values := make([]float64, 0, len(runs))
		maxValues := make([]float64, 0, len(runs))
		for _, run := range runs {
			qpsValues = append(qpsValues, run.Stats.QPS)
			p95Values = append(p95Values, run.Stats.P95Latency)
			p99Values = append(p99Values, run.Stats.P99Latency)
			maxValues = append(maxValues, run.Stats.MaxLatency)
		}
		summaries = append(summaries, benchmarkSummary{
			Implementation: k.implementation,
			Workers:        k.workers,
			Runs:           len(runs),
			QPS:            summarizeValues(qpsValues),
			P95Latency:     summarizeValues(p95Values),
			P99Latency:     summarizeValues(p99Values),
			MaxLatency:     summarizeValues(maxValues),
		})
	}
	return summaries
}

func summarizeValues(values []float64) summaryStatistics {
	if len(values) == 0 {
		return summaryStatistics{}
	}
	minValue := values[0]
	maxValue := values[0]
	sum := 0.0
	for _, value := range values {
		sum += value
		if value < minValue {
			minValue = value
		}
		if value > maxValue {
			maxValue = value
		}
	}
	return summaryStatistics{
		Mean: sum / float64(len(values)),
		Min:  minValue,
		Max:  maxValue,
	}
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func exitf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}
