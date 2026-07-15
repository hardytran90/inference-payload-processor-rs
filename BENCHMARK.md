# Performance Benchmark: Rust vs Go ext_proc Implementation

## Overview

This benchmark compares a Rust implementation of the Envoy ext_proc (External Processing) plugin framework against the existing Go implementation from [gateway-api-inference-extension](https://github.com/kubernetes-sigs/gateway-api-inference-extension). Both implementations run the same plugin chain for AI inference API translation.

## What Was Tested

The ext_proc server receives inference requests from Envoy and runs a chain of plugins:

1. **body-field-to-header** — extracts `model` from the JSON body → sets `X-Gateway-Model-Name` header for routing
2. **api-translation** — translates request/response between OpenAI Chat Completions format and provider-native APIs (Anthropic Messages API, Azure OpenAI, Vertex AI, AWS Bedrock)
3. **apikey-injection** — reads API credentials from Kubernetes Secrets and injects provider-specific auth headers

The benchmark uses **Anthropic translation** — the heaviest provider, requiring full request body transformation (OpenAI → Anthropic Messages API) and full response transformation back.

## Test Setup

- **Cluster**: OpenShift on AWS (us-east-2), single node
- **Upstream simulator**: llm-katan echo server (simulates AI provider responses)
- **Gateway**: Dedicated Envoy Gateway with `BUFFERED` ext_proc mode
- **Load generator**: [`work2`](https://github.com/giltene/work2) (corrects for coordinated omission) running on an EC2 t3.medium in the same AWS region — 2.7ms connect time to the gateway ELB
- **Rate**: Constant 100 req/s for 60 seconds
- **All logging and tracing disabled** on both Go and Rust for fair comparison
- **CPU/Memory**: Measured via `kubectl top pods` during sustained load

## Results

| Metric | Go (BBR framework) | Rust (this repo) | Difference |
|--------|-------------------|------------------|------------|
| p50 latency | 9.55ms | **8.68ms** | **Rust 9% faster** |
| p90 latency | 13.18ms | **10.77ms** | **Rust 18% faster** |
| p99 latency | 19.71ms | **18.66ms** | **Rust 5% faster** |
| p99.9 latency | 45.89ms | **37.79ms** | **Rust 18% faster** |
| CPU under load | 65 millicores | **20 millicores** | **Rust 69% less CPU** |
| Memory (RSS) | 52 MiB | **1 MiB** | **Rust 52x less memory** |

Both implementations achieved 100% success rate (6002 requests in 60 seconds, zero errors).

## Analysis

### Why Rust uses less CPU

Go's garbage collector runs periodically during request processing, consuming CPU cycles for heap scanning and object freeing. Rust frees memory deterministically when values go out of scope — no GC overhead.

### Why Rust uses dramatically less memory

Go's runtime reserves ~10-15 MiB at startup (goroutine scheduler, GC metadata, stack pools). Every `map[string]any` for JSON body parsing allocates on the Go heap. The GC keeps extra headroom to avoid frequent collection.

Rust's `serde_json::Value` allocations are freed immediately when they leave scope. No runtime overhead, no GC headroom.

### Why latency is better at the tail (p99+)

Go's garbage collector causes occasional Stop-The-World pauses (~1-10ms) that show up as tail latency spikes. `work2`'s coordinated omission correction ensures these pauses are accurately reflected in the latency percentiles. Rust has no GC, so latency is deterministic.

## Reproducing

```bash
# Build and run the Rust server
cd crates/server
cargo run --release -- --grpc-port 9004 --vertex-project test --vertex-location us-central1 --vertex-endpoint openapi

# Run work2 (from same region as cluster for stable results)
work2 -t2 -c10 -d60s -R100 --latency \
  -s post.lua \
  http://<gateway-elb>/v1/chat/completions
```

## Test Coverage

33 tests covering:
- Framework: CycleState, InferenceMessage mutation tracking, PluginError codes (24 tests)
- Plugins: body-field-to-header (5 tests)
- Server: metrics, health (4 tests)
