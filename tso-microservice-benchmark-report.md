# TSO Microservice Benchmark Report

Generated at: 2026-03-19 11:25 CST

## Scope

This report compares the current Go TSO microservice (`bin/pd-server services tso`) with the current Rust implementation (`tso-server-rs/target/release/tso-server-rs`) in the same workspace.

Result files:

- Raw JSON: `tso-microservice-benchmark-results.json`
- Benchmark harness: `tools/tso-benchcmp/main.go`

## Environment

- Repository commit: `a1f2017a6c01f686a2f0c365d23b570c30c7d604`
- Branch: `feature-tso-rs`
- OS: `Darwin 24.2.0 arm64`
- Logical CPUs seen by the benchmark process: `10`
- Go toolchain: `go1.25.6`
- Go binary under test: `bin/pd-server`
- Go binary version:

```text
Release Version: v9.0.0-beta.2.pre-277-ga1f2017a6-dirty
Edition: Community
Kernel Type: Classic
Git Commit Hash: a1f2017a6c01f686a2f0c365d23b570c30c7d604
Git Branch: feature-tso-rs
UTC Build Time:  2026-03-19 03:01:55
```

- Rust binary under test: `tso-server-rs/target/release/tso-server-rs`
- Rust binary build: `cargo build --release --offline`
- Note: the current Rust binary does not expose a version flag, so it is treated as the release binary built from the same workspace commit above.

## Method

- Single-node TSO microservice only. Default keyspace group (`0`) only.
- Each measured run used a fresh embedded etcd instance and a preloaded `/pd/cluster_id`.
- Go and Rust were never run concurrently.
- The benchmark talks directly to `tsopb.TSO/Tso` over gRPC on loopback.
- `pd-tso-bench` was not used because it initializes through PD `GetMembers` / `GetClusterInfo`, while standalone TSO microservices do not expose the full PD surface.
- Before each timed run, the harness waited until a real `Tso` request succeeded, then warmed up for `3s`.
- Timed measurement duration: `10s`
- Worker levels: `64`, `256`, `1024`
- Rounds per worker level: `3`
- gRPC percentile sampling: `1 / 1024` requests
- `avg`, `max`, and `>Xms` counters are computed from all requests, not just samples.

Reproduction commands:

```bash
make pd-server-basic
cd tso-server-rs && cargo build --release --offline
cd ../tools && go build -o ../bin/tso-benchcmp ./tso-benchcmp
cd ..
./bin/tso-benchcmp \
  -workers 64,256,1024 \
  -rounds 3 \
  -warmup 3s \
  -duration 10s \
  -output ./tso-microservice-benchmark-results.json
```

## Executive Summary

- At `64` workers, Go is clearly better: Rust is `20.14%` lower in throughput, with slightly worse `p95` and noticeably worse `p99`.
- At `256` workers, Rust slightly passes Go: throughput is `1.16%` higher, `p95` is `15.66%` lower, and `p99` is `21.64%` lower.
- At `1024` workers, Rust is clearly ahead: throughput is `35.56%` higher, `p95` is `26.82%` lower, and `p99` is slightly lower as well.
- Conclusion: the current Rust implementation is not uniformly faster at low concurrency, but it is already stronger in the higher-load region where the service is closer to saturation.

## Summary Table

| Workers | Impl | Mean QPS | Mean p95 (ms) | Mean p99 (ms) | Mean Max (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| 64 | Go | 343,076.91 | 0.365 | 0.847 | 78.983 |
| 64 | Rust | 273,987.33 | 0.393 | 1.092 | 116.098 |
| 256 | Go | 494,300.09 | 1.218 | 3.107 | 69.468 |
| 256 | Rust | 500,052.23 | 1.027 | 2.435 | 161.423 |
| 1024 | Go | 478,426.68 | 5.477 | 7.765 | 96.584 |
| 1024 | Rust | 648,552.02 | 4.008 | 7.668 | 76.119 |

## Relative Rust vs Go

| Workers | QPS Delta | p95 Delta | p99 Delta | Readout |
| --- | ---: | ---: | ---: | --- |
| 64 | -20.14% | +7.73% | +28.81% | Go wins clearly |
| 256 | +1.16% | -15.66% | -21.64% | Rust wins slightly |
| 1024 | +35.56% | -26.82% | -1.25% | Rust wins clearly |

Negative latency delta means Rust is lower than Go.

## Additional Tail Observations

- At `256` workers, average `>1ms` ratio was `8.41%` for Go and `5.28%` for Rust.
- At `1024` workers, average `>10ms` ratio was `0.388%` for Go and `0.364%` for Rust.
- Max latency is noisy and should not be the primary decision metric here. One obvious outlier is Rust `256` workers round 1 with a `330.178ms` max, while its `p95/p99` in the same run remained better than Go.

## Raw Per-Round Results

### 64 Workers

| Impl | Round | QPS | Avg (ms) | p95 (ms) | p99 (ms) | Max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Go | 1 | 310,586.40 | 0.206 | 0.419 | 1.015 | 124.480 |
| Rust | 1 | 265,555.89 | 0.241 | 0.406 | 1.178 | 116.586 |
| Rust | 2 | 269,839.73 | 0.237 | 0.407 | 1.252 | 162.151 |
| Go | 2 | 357,858.89 | 0.179 | 0.334 | 0.699 | 66.543 |
| Go | 3 | 360,785.43 | 0.177 | 0.343 | 0.829 | 45.926 |
| Rust | 3 | 286,566.37 | 0.223 | 0.367 | 0.845 | 69.556 |

### 256 Workers

| Impl | Round | QPS | Avg (ms) | p95 (ms) | p99 (ms) | Max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Go | 1 | 491,793.42 | 0.520 | 1.233 | 3.066 | 114.996 |
| Rust | 1 | 482,992.52 | 0.530 | 1.085 | 2.529 | 330.178 |
| Rust | 2 | 500,910.30 | 0.511 | 1.019 | 2.495 | 65.668 |
| Go | 2 | 488,735.50 | 0.524 | 1.234 | 3.456 | 64.010 |
| Go | 3 | 502,371.37 | 0.509 | 1.187 | 2.799 | 29.399 |
| Rust | 3 | 516,253.87 | 0.496 | 0.977 | 2.280 | 88.424 |

### 1024 Workers

| Impl | Round | QPS | Avg (ms) | p95 (ms) | p99 (ms) | Max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Go | 1 | 465,176.69 | 2.200 | 5.529 | 7.996 | 41.814 |
| Rust | 1 | 641,582.50 | 1.596 | 3.911 | 6.890 | 75.391 |
| Rust | 2 | 622,362.93 | 1.645 | 4.482 | 9.950 | 97.350 |
| Go | 2 | 480,358.58 | 2.131 | 5.422 | 7.718 | 217.226 |
| Go | 3 | 489,744.77 | 2.090 | 5.478 | 7.580 | 30.712 |
| Rust | 3 | 681,710.63 | 1.502 | 3.632 | 6.163 | 55.617 |

## Interpretation

- If the target workload is moderate to high concurrency, the Rust rewrite is already competitive and, at high concurrency, materially better than the current Go service on this machine.
- The current Rust build still regresses in the low-concurrency region. That likely points to fixed per-request overheads or stream/dispatch costs that matter before the service saturates.
- The high-concurrency result is the most important signal for a global TSO service. In that region, Rust is not only faster in throughput but also lower in `p95`, which is the strongest result in this report.

## Caveats

- This is a single-host loopback benchmark, not a multi-node cluster benchmark.
- The service topology is single-node only, so leader election overhead is minimal after startup.
- Percentiles are sampled, not fully histogrammed.
- Standalone TSO gRPC was measured directly; PD proxy mode and follower proxy mode were not part of this comparison.
