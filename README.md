# gRPC Slot Speed Benchmark

Compare slot delivery speed across multiple Solana gRPC providers (Yellowstone/Geyser).

Connects to N providers simultaneously, subscribes to slot updates, and tracks which provider delivers each slot first with percentile latency stats (avg, p50, p95, p99).

## Setup

```bash
cp providers.yaml.example providers.yaml
```

Edit `providers.yaml` with your endpoints and tokens:

```yaml
providers:
  - name: Solami
    endpoint: https://grpc-ams.solami.fast
    token: your_token

  - name: Shyft
    endpoint: https://shyft-grpc-endpoint.com
    token: your_token
```

Add as many providers as you want.

## Run

```bash
RUST_LOG=info cargo run
```

Or specify a custom config path:

```bash
RUST_LOG=info cargo run -- custom.yaml
```

## Output

```
====== SUMMARY after 77 compared slots ======
  Solami: 50/77 wins (64.9%) | avg: 7.80ms, p50: 4.13ms, p95: 41.54ms, p99: 43.77ms
  Shyft: 27/77 wins (35.1%) | avg: 8.79ms, p50: 5.58ms, p95: 23.22ms, p99: 28.25ms
================================================
```
