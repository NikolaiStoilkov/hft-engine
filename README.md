# HFT Engine

A high-frequency trading (HFT) execution engine written in Go. The engine continuously ingests simulated market signals across multiple asset classes (equities, crypto, forex), routes each signal to the appropriate execution algorithm (Market, VWAP, or TWAP), forwards the resulting order to a simulated exchange adapter, and streams execution reports in real time to any number of gRPC subscribers. The entire pipeline is instrumented with OpenTelemetry distributed tracing and exposes a pprof debug/health HTTP endpoint.

---

## Table of Contents

1. [Project Layout](#1-project-layout)
2. [Domain Types — `internal/assets`](#2-domain-types--internalassets)
3. [Worker Pool — `internal/engine/worker_pool.go`](#3-worker-pool--internalengineworker_poolgo)
4. [Execution Engine — `internal/engine/engine.go`](#4-execution-engine--internalengineenginego)
5. [Execution Algorithms — `internal/algorithms`](#5-execution-algorithms--internalalgorithms)
   - 5.1 [VWAP — `vwap.go`](#51-vwap--vwapgo)
   - 5.2 [TWAP — `twap.go`](#52-twap--twapgo)
6. [Exchange Adapters — `internal/exchange`](#6-exchange-adapters--internalexchange)
7. [Monitoring — `internal/monitoring`](#7-monitoring--internalmonitoring)
8. [gRPC Server — `pkg/grpcserver`](#8-grpc-server--pkggrpcserver)
9. [Protobuf Contract — `proto/execution`](#9-protobuf-contract--protoexecution)
10. [Entry Point — `cmd/server/main.go`](#10-entry-point--cmdservermain)
11. [End-to-End Signal Lifecycle](#11-end-to-end-signal-lifecycle)
12. [Configuration Reference](#12-configuration-reference)
13. [Running & Building](#13-running--building)
14. [Testing](#14-testing)

---

## 1. Project Layout

```
hft-engine/
├── cmd/server/main.go              # Binary entry point
├── internal/
│   ├── assets/assets.go            # Core domain types (signals, orders, reports)
│   ├── algorithms/
│   │   ├── vwap.go                 # VWAP tracker + handler
│   │   └── twap.go                 # TWAP scheduler + handler
│   ├── engine/
│   │   ├── engine.go               # Execution engine (dispatch + fan-out)
│   │   └── worker_pool.go          # Concurrent worker pool
│   ├── exchange/adapter.go         # Exchange adapter interface + simulators
│   └── monitoring/telemetry.go     # OpenTelemetry + pprof debug server
├── pkg/
│   ├── grpcserver/server.go        # gRPC service implementation
│   └── proto/execution/            # Generated protobuf Go code
└── proto/execution/execution.proto # Protobuf service definition
```

**Why this layout?**  
`internal/` packages are not importable by external modules — they contain business logic that must stay private. `pkg/` contains code designed to be a stable, public-facing interface (the gRPC server). `cmd/` holds the runnable binary and wires everything together.

---

## 2. Domain Types — `internal/assets`

**File:** `internal/assets/assets.go`

This package defines every shared data structure used across all layers. Nothing in it imports any other project package — it is the foundation all other packages depend on.

| Type | Purpose |
|---|---|
| `AssetClass` | String enum: `STOCK`, `CRYPTO`, `FOREX` |
| `Instrument[M]` | Generic container tying a trading symbol to its asset-class-specific metadata (`StockMeta`, `CryptoMeta`, `ForexMeta`) |
| `MarketSignal` | The unit of work flowing through the entire pipeline. Carries `Symbol`, `AssetClass`, `Exchange`, `Price`, `Volume`, `ReceivedAt` (timestamp used for latency measurement), and `Direction` (`-1` sell, `0` neutral, `+1` buy) |
| `Order` | Represents a single order being placed: ID, symbol, side, quantity, algorithm used, and creation time |
| `ExecutionReport` | Embeds `Order` and adds fill details: `FilledQty`, `AvgPrice`, `VWAP`, `Status`, `ExecutedAt`, and end-to-end `Latency` measured from `ReceivedAt` |
| `ExecutionAlgo` | String enum: `MARKET`, `VWAP`, `TWAP` |
| `OrderSide` | `BUY` / `SELL` |
| `OrderStatus` | `PENDING`, `FILLED`, `PARTIAL`, `REJECTED`, `CANCELED` |

**Why generics for `Instrument`?**  
Different asset classes carry completely different metadata (e.g., a stock has an ISIN; crypto has a network; forex has a pip value). A generic `Instrument[M]` avoids an `interface{}` field while still sharing the common `Symbol`/`AssetClass` fields in one struct.

---

## 3. Worker Pool — `internal/engine/worker_pool.go`

**File:** `internal/engine/worker_pool.go`

The `WorkerPool` is the concurrency backbone of the engine. Its job is to take incoming `MarketSignal` values, process them in parallel across many goroutines, and emit `*ExecutionReport` values downstream — all without blocking the producer.

### Structure

```
Producer → signalCh (buffered 65 536) → [Worker 0…31] → resultCh (buffered 16 384) → consumer
```

### Key fields

| Field | Type | Description |
|---|---|---|
| `signalCh` | `chan MarketSignal` | Non-blocking inbound queue. Capacity: `SignalBufferSize` (default **65 536**) |
| `resultCh` | `chan *ExecutionReport` | Non-blocking outbound queue. Capacity: `ResultBufferSize` (default **16 384**) |
| `processed` | `atomic.Int64` | Total signals processed successfully |
| `errors` | `atomic.Int64` | Total handler errors + dropped signals |
| `totalLatNs` | `atomic.Int64` | Cumulative nanosecond latency for average calculation |

All counters use `sync/atomic` — no mutex required, which keeps hot-path overhead minimal.

### `Submit(sig MarketSignal) error`

Uses a **non-blocking send** (`select { case signalCh <- sig: … default: … }`). If the channel is full the signal is dropped immediately and the error counter is incremented. This is intentional: in HFT, a stale signal is worse than no signal at all — backpressure must never cascade to the market feed.

### `runWorker(ctx, id)`

Each of the **32 workers** (default) runs in its own goroutine, ranging over `signalCh`. For each signal it:

1. Creates a **per-signal context** with a `WorkerTimeout` deadline (default **50 ms**). This prevents a slow exchange call from blocking a worker indefinitely.
2. Calls the `SignalHandler` (the engine's `dispatch` function).
3. Records nanosecond latency and increments `processed`.
4. If an error occurs, increments `errors` and skips to the next signal.
5. Sends the resulting `*ExecutionReport` to `resultCh` with a non-blocking select — if the result channel is also full, the report is logged and dropped (the engine's fan-out loop is the consumer here).

### `Shutdown()`

Protected by `sync.Once` to prevent double-close panics. Closes `signalCh`, waits for all workers to drain and exit (`wg.Wait()`), then closes `resultCh` to signal the downstream fan-out goroutine.

### `PoolStats`

`Stats()` returns a snapshot of `Processed`, `Errors`, `AvgLatencyMs`, and `QueueDepth` (live `len(signalCh)`). This is printed every 5 seconds by the main process.

---

## 4. Execution Engine — `internal/engine/engine.go`

**File:** `internal/engine/engine.go`

`ExecutionEngine` sits between the `WorkerPool` and the rest of the system. It owns:

- An `AlgorithmRouter` — a `map[ExecutionAlgo]SignalHandler` resolved at startup.
- A map of exchange `Adapter`s keyed by exchange name.
- A list of subscriber channels for fan-out.
- An OpenTelemetry tracer.

### `dispatch(ctx, sig) (*ExecutionReport, error)`

This is the `SignalHandler` passed to the `WorkerPool`. It is called by every worker for every signal.

**Step 1 — Algorithm selection:**  
```
Direction == 0  →  AlgoMarket
Direction != 0  →  AlgoVWAP
```
If a direction (non-zero) is present the signal is considered a directional order and is routed to the VWAP handler. Neutral signals (`Direction == 0`) go to the simple market order handler. (TWAP is available in the router but not yet selected by the routing logic — it is wired in `main.go` and can be enabled by extending the condition.)

**Step 2 — Span creation:**  
An OpenTelemetry span named `"dispatch"` is opened with `symbol`, `exchange`, and `asset_class` attributes. Any errors are recorded on the span before returning.

**Step 3 — Handler execution:**  
The chosen `SignalHandler` (one of `MarketOrderHandler`, `VWAPHandler`, or `TWAPHandler`) is called and returns an `*ExecutionReport`.

**Step 4 — Exchange adapter:**  
The engine looks up `exchanges[sig.Exchange]`. If found, `adapter.SendOrder(ctx, report)` is called. The adapter simulates network latency and potential rejections. If the exchange is unknown, the report is returned as-is with a warning log (forward-compatible: new exchanges don't crash the engine).

### `Subscribe / Unsubscribe`

Any caller can subscribe to results by calling `Subscribe(bufSize)`, which returns a `chan *ExecutionReport`. The engine keeps all subscriber channels in a slice guarded by `sync.RWMutex`.

### `resultFanOut()`

A single background goroutine drains `pool.Results()` and sends each `*ExecutionReport` to every subscriber channel using non-blocking sends (slow consumers are silently skipped — the engine is never paused by a subscriber). When the pool's result channel is closed (on shutdown), it closes all subscriber channels and clears the slice.

### `MarketOrderHandler`

A plain function (not a closure) that converts a `MarketSignal` into an instantly-filled `ExecutionReport` at the signal's price. The order ID is `MKT-<UnixNano>`. The side is always `BUY` — market orders in this engine represent "execute at market price regardless of direction."

---

## 5. Execution Algorithms — `internal/algorithms`

### 5.1 VWAP — `vwap.go`

**File:** `internal/algorithms/vwap.go`

**What is VWAP?** Volume-Weighted Average Price = Σ(price × volume) / Σ(volume). It is the benchmark price commonly used by institutional traders to measure execution quality.

#### `VWAPTracker`

A concurrent, per-symbol running VWAP tracker. Internally it holds a `map[string]*vwapBucket`, guarded by `sync.RWMutex`. Each bucket carries:

- `totalValue` — running sum of `price × volume`
- `totalVolume` — running sum of volume
- `tradeCount` — number of trades observed

The bucket itself is protected by its own `sync.Mutex`, so reads and writes to different symbols are fully independent.

**`Record(symbol, price, volume)`** — the hot path. First tries a read lock to find the bucket; only escalates to a write lock when a new symbol is encountered (double-checked locking pattern). Updates the bucket atomically under the bucket's own mutex.

**`VWAP(symbol)`** — returns the current VWAP for a symbol or `0` if unknown.

**`Snapshot(symbol)`** — returns a `VWAPSnapshot` with `VWAP`, `TotalVolume`, `TotalValue`, and `TradeCount`. Used by the gRPC `GetVWAP` RPC.

**`AllSnapshots()`** — collects snapshots for every tracked symbol; used internally.

#### `VWAPHandler(tracker)`

Returns a `SignalHandler` closure capturing the shared `VWAPTracker`. For each signal it:

1. Validates that volume > 0.
2. Calls `tracker.Record(...)` to update the running VWAP with the new trade.
3. Reads back `tracker.VWAP(symbol)` (falls back to `sig.Price` if no prior data).
4. Derives the `OrderSide` from `sig.Direction` (negative → SELL, positive or neutral → BUY).
5. Returns a filled `ExecutionReport` priced at the current VWAP. The order ID is `VWAP-<SYMBOL>-<UnixNano>`.

### 5.2 TWAP — `twap.go`

**File:** `internal/algorithms/twap.go`

**What is TWAP?** Time-Weighted Average Price execution splits a large order into equal-sized child orders placed at fixed time intervals. This minimises market impact by spreading volume over time.

#### `TWAPConfig`

| Field | Default | Description |
|---|---|---|
| `Slices` | 5 (in `main.go`) | Number of equal time slices |
| `Interval` | 100 ms (in `main.go`) | Minimum time between consecutive slices |

#### `twapSchedule`

Tracks the state of one symbol's ongoing TWAP execution:

- `totalQty` / `sliceQty` — total order quantity and per-slice quantity.
- `slicesFilled` / `totalSlices` — progress counter.
- `sumPrice` — running sum of prices seen at each slice (used to compute average execution price).
- `lastSliceAt` — timestamp of the last filled slice (throttle gate).

#### `nextSlice(currentPrice)`

Called on every incoming signal for the symbol. If `time.Since(lastSliceAt) < interval`, the interval has not elapsed and it returns `(0, 0, false)` — the caller treats this as "not yet time for a new slice" and returns a `PENDING` report. Otherwise it:

1. Computes `sliceQty` (equalises the last slice to avoid rounding drift).
2. Adds `currentPrice` to `sumPrice`, increments `slicesFilled`.
3. Returns `(sliceQty, avgPrice, done)` where `avgPrice` is the running average of execution prices so far.

#### `TWAPHandler(cfg)`

Returns a `SignalHandler` closure with its own `sync.Mutex`-protected `map[string]*twapSchedule`. For each signal it:

1. Looks up (or creates) the schedule for the symbol. If the existing schedule is complete (`slicesFilled >= totalSlices`), a new schedule is started from scratch.
2. Calls `sched.nextSlice(sig.Price)`.
   - If interval has not elapsed → returns `PENDING` report (acknowledging the signal but not yet executing).
   - If a slice fires → returns `PARTIAL` report (or `FILLED` when the last slice completes) with `FilledQty` = slice quantity and `AvgPrice` = running price average.

---

## 6. Exchange Adapters — `internal/exchange`

**File:** `internal/exchange/adapter.go`

### `Adapter` interface

```go
type Adapter interface {
    SendOrder(ctx context.Context, report *ExecutionReport) error
    Name() string
}
```

Any real exchange integration (FIX protocol, REST API, direct co-location socket) would implement this interface. The engine calls `SendOrder` after the algorithm handler runs; the adapter mutates `report.Status` to `FILLED` or `REJECTED`.

### `SimulatedAdapter`

Simulates an exchange gateway with two configurable parameters:

| Parameter | Description |
|---|---|
| `latency time.Duration` | Simulated round-trip time to the exchange using `time.After` inside a `select`. The per-signal worker context timeout (50 ms) will cancel before this if latency exceeds the budget. |
| `rejectRate float64` | Fraction of orders to reject (e.g. `0.01` = 1%). Implemented as `orderCount % 100 / 100.0 < rejectRate` — deterministic, not random, so tests are reproducible. |

### `DefaultAdapters()`

Returns the four pre-configured simulated adapters registered in `main.go`:

| Exchange | Simulated Latency | Reject Rate |
|---|---|---|
| NYSE | 2 ms | 1% |
| NASDAQ | 1.5 ms | 0.5% |
| BINANCE | 3 ms | 2% |
| FOREX | 0.8 ms | 0.1% |

---

## 7. Monitoring — `internal/monitoring`

**File:** `internal/monitoring/telemetry.go`

### OpenTelemetry Tracing (`Telemetry`)

`NewTelemetry(ctx, serviceName, version)` sets up a global OpenTelemetry `TracerProvider`:

1. **Exporter:** `stdouttrace` with pretty-printing — traces are written to stdout in JSON. In production this would be replaced with an OTLP exporter pointing to Jaeger, Tempo, or a cloud backend.
2. **Resource:** Identifies the service with `service.name` and `service.version` semantic convention attributes.
3. **Sampler:** `AlwaysSample()` — every span is recorded. In production this would be a probabilistic or rate-limited sampler.
4. **Shutdown:** `tel.Shutdown(ctx)` flushes the batcher and closes the exporter gracefully. Called from `main` with a 5-second deadline.

Each call to `engine.dispatch` creates a child span named `"dispatch"` with `symbol`, `exchange`, and `asset_class` attributes. Errors are attached with `span.RecordError(err)`.

### Debug HTTP Server (`DebugServer`)

`NewDebugServer(addr)` starts an HTTP server (default `:6060`) with two routes:

| Route | Description |
|---|---|
| `/debug/pprof/*` | Go runtime profiling (CPU, heap, goroutines, traces). Standard `net/http/pprof` profiles, accessible via `go tool pprof`. |
| `/healthz` | Returns HTTP 200 `"ok"`. Used by load balancers and orchestration platforms (Kubernetes liveness probe, etc.) |

The server is started in a background goroutine and gracefully shut down in `main` with a 3-second deadline.

---

## 8. gRPC Server — `pkg/grpcserver`

**File:** `pkg/grpcserver/server.go`

Implements the `ExecutionService` defined in the protobuf contract and exposes it over TCP.

### `New(eng, tracker, opts...)`

Creates a `grpc.Server`, registers the `ExecutionServiceServer` implementation, and wraps both. The `opts` variadic allows injecting middleware (TLS, interceptors, etc.) without changing the constructor signature.

### RPC: `SubscribeExecutionLogs` (server-side streaming)

**From:** client sends `SubscribeRequest{client_id, symbols[]}`  
**To:** server streams `ExecutionLog` messages until the client disconnects or the server shuts down.

1. Builds a **symbol filter** from `req.GetSymbols()`. An empty list means "all symbols." The filter is a closure over a `map[string]struct{}` for O(1) lookup.
2. Calls `eng.Subscribe(256)` to get a dedicated buffered channel of `*ExecutionReport` values from the engine's fan-out goroutine.
3. Enters a `select` loop:
   - `ctx.Done()` → client disconnected, return `nil`.
   - `ch` receive → if the report passes the symbol filter, convert it to a `pb.ExecutionLog` proto message and call `stream.Send(log)`.
4. On return, `defer eng.Unsubscribe(ch)` closes and removes the channel from the fan-out list.
5. `s.mu` (`sync.WaitGroup`) tracks in-flight streams so `GracefulStop()` waits for all streams to finish before returning.

### RPC: `GetVWAP` (unary)

**From:** client sends `VWAPRequest{symbol}`  
**To:** server returns `VWAPResponse{symbol, vwap, total_volume, total_value, trade_count}` or a gRPC error.

1. Trims and validates the symbol (empty → `codes.InvalidArgument`).
2. Calls `tracker.Snapshot(sym)` — if no data exists yet → `codes.NotFound`.
3. Maps the `VWAPSnapshot` fields directly into the proto response.

### `reportToProto`

Converts an `*assets.ExecutionReport` to `*pb.ExecutionLog`. `Timestamp` is stored as `UnixNano` (int64) for maximum precision.

---

## 9. Protobuf Contract — `proto/execution`

**File:** `proto/execution/execution.proto`  
**Generated Go code:** `pkg/proto/execution/`

```protobuf
service ExecutionService {
  rpc SubscribeExecutionLogs(SubscribeRequest) returns (stream ExecutionLog);
  rpc GetVWAP(VWAPRequest) returns (VWAPResponse);
}
```

| Message | Fields |
|---|---|
| `ExecutionLog` | `order_id`, `symbol`, `asset_class`, `quantity`, `price`, `vwap`, `status`, `timestamp` (UnixNano), `exchange`, `algo` |
| `SubscribeRequest` | `client_id`, `symbols` (repeated, empty = all) |
| `VWAPRequest` | `symbol` |
| `VWAPResponse` | `symbol`, `vwap`, `total_volume`, `total_value`, `trade_count` |

The generated files (`execution.pb.go`, `execution_grpc.pb.go`) are committed to source control so that building the project requires only the Go toolchain, not `protoc`.

---

## 10. Entry Point — `cmd/server/main.go`

**File:** `cmd/server/main.go`

`main()` wires the entire system up in a defined order and manages graceful shutdown via deferred calls and a context cancellation chain.

### Startup sequence

**Step 1 — Structured logger**  
`slog` is configured with a text handler at `DEBUG` level, writing to stdout. All packages use `log/slog` for consistent, structured log output.

**Step 2 — Signal context**  
`signal.NotifyContext` creates a context that is cancelled on `SIGINT` (Ctrl-C) or `SIGTERM`. The `<-ctx.Done()` at the bottom of `main` blocks until either signal fires. All long-running goroutines receive this context and return when it is cancelled.

**Step 3 — Telemetry**  
`monitoring.NewTelemetry(ctx, "hft-engine", "0.1.0")` initialises OpenTelemetry and registers the global tracer provider. A deferred `tel.Shutdown` (5 s deadline) flushes any in-flight spans.

**Step 4 — Debug server**  
`monitoring.NewDebugServer(":6060")` starts the pprof/healthz HTTP server. Deferred `debugSrv.Shutdown` (3 s deadline).

**Step 5 — Exchange adapters**  
`exchange.DefaultAdapters()` constructs the four simulated exchange adapters (NYSE, NASDAQ, BINANCE, FOREX).

**Step 6 — Algorithm router**  
A `engine.AlgorithmRouter` map is built:
- `AlgoMarket` → `engine.MarketOrderHandler` (instant fill at signal price)
- `AlgoVWAP` → `algorithms.VWAPHandler(tracker)` (VWAP-priced fill)
- `AlgoTWAP` → `algorithms.TWAPHandler({Slices: 5, Interval: 100ms})` (time-sliced fill)

**Step 7 — Execution engine**  
`engine.NewExecutionEngine(engine.DefaultConfig(), router, adapters)` starts the 32-worker pool and the fan-out goroutine.

**Step 8 — gRPC server**  
`grpcserver.New(eng, tracker)` is run in a goroutine listening on `:50051`. Deferred `srv.GracefulStop()` waits for in-flight RPCs.

**Step 9 — Demo goroutines**

| Goroutine | Interval | Description |
|---|---|---|
| `runSignalGenerator` | 100 µs | Fires a random `MarketSignal` for one of 6 pre-configured instruments. Price walks ±0.01% per tick (random walk). Direction is random: -1, 0, or +1. Calls `eng.Submit()`; if the queue is full, sleeps 1 ms. |
| `runStatsReporter` | 5 s | Calls `eng.Stats()` and logs `processed`, `errors`, `avg_latency_ms`, `queue_depth`. |

**Step 10 — Block and shutdown**  
`<-ctx.Done()` blocks until a signal is received. Deferred functions then shut down in LIFO order: gRPC server → engine → debug server → telemetry.

### Demo instruments

| Symbol | Exchange | Asset Class | Seed Price |
|---|---|---|---|
| AAPL | NASDAQ | STOCK | $175.00 |
| MSFT | NASDAQ | STOCK | $380.00 |
| TSLA | NYSE | STOCK | $210.00 |
| BTC-USDT | BINANCE | CRYPTO | $65 000.00 |
| ETH-USDT | BINANCE | CRYPTO | $3 200.00 |
| EUR-USD | FOREX | FOREX | 1.0850 |

---

## 11. End-to-End Signal Lifecycle

This section traces one `MarketSignal` from creation to delivery to a gRPC client.

```
[100 µs ticker]
    │
    ▼
runSignalGenerator
  Picks a random symbol, bumps its price with a ±0.01% random walk,
  randomly assigns Direction ∈ {-1, 0, 1}.
    │
    ▼
eng.Submit(sig)
  ─→ pool.Submit(sig)
       Non-blocking send to signalCh (cap 65 536).
       If full: drop + increment errors counter.
    │
    ▼ (consumed by one of 32 workers)
WorkerPool.runWorker
  Creates a 50 ms timeout context for this signal.
  Calls handler(ctx, sig)  ─→  engine.dispatch(ctx, sig)
    │
    ▼
engine.dispatch
  Opens OTel span "dispatch" with symbol/exchange/asset_class attributes.
  Routes: Direction!=0 → AlgoVWAP, else → AlgoMarket.
  Calls the chosen SignalHandler:

  ┌─ AlgoMarket ──────────────────────────────────────────────────────┐
  │  MarketOrderHandler: fills immediately at sig.Price.              │
  │  Returns ExecutionReport{Status: FILLED, AvgPrice: sig.Price}.   │
  └───────────────────────────────────────────────────────────────────┘

  ┌─ AlgoVWAP ────────────────────────────────────────────────────────┐
  │  VWAPHandler(tracker):                                            │
  │    tracker.Record(symbol, price, volume)  ← updates running VWAP │
  │    currentVWAP = tracker.VWAP(symbol)                            │
  │    Returns ExecutionReport{Status: FILLED, AvgPrice: currentVWAP}│
  └───────────────────────────────────────────────────────────────────┘

  ┌─ AlgoTWAP (not yet auto-selected, available in router) ───────────┐
  │  TWAPHandler(cfg):                                                │
  │    Looks up/creates twapSchedule for symbol.                      │
  │    Checks if cfg.Interval has elapsed since last slice.           │
  │    If not: returns PENDING report (no quantity filled yet).       │
  │    If yes: fills sliceQty, returns PARTIAL (or FILLED on last).   │
  └───────────────────────────────────────────────────────────────────┘

  Looks up exchanges[sig.Exchange].
  Calls adapter.SendOrder(ctx, report):
    ─ Sleeps for simulated latency (via time.After inside select).
    ─ Deterministically rejects ~rejectRate% of orders.
    ─ Sets report.Status = FILLED (or REJECTED).

  Returns *ExecutionReport to the worker.
    │
    ▼
WorkerPool.runWorker
  Records latency (now - start) in totalLatNs.
  Increments processed.
  Non-blocking send to resultCh (cap 16 384).
    │
    ▼ (consumed by fan-out goroutine)
engine.resultFanOut
  Holds subsMu.RLock().
  For each subscriber channel: non-blocking send of *ExecutionReport.
    │
    ▼ (received by gRPC subscriber goroutine)
grpcserver.SubscribeExecutionLogs
  Applies symbol filter.
  Converts *ExecutionReport → *pb.ExecutionLog via reportToProto.
  Calls stream.Send(log) → delivered to gRPC client.
```

**Total path latency** is recorded in `ExecutionReport.Latency = time.Since(sig.ReceivedAt)`. With the default worker pool configuration (32 workers, 50 ms timeout) and NASDAQ's 1.5 ms simulated latency, typical end-to-end latency is 1.5–3 ms per signal.

---

## 12. Configuration Reference

All configuration is currently set as constants/defaults in code. Future work could expose these via environment variables or a config file.

| Setting | Location | Default | Description |
|---|---|---|---|
| gRPC address | `main.go` | `:50051` | TCP address for the gRPC server |
| Debug address | `main.go` | `:6060` | TCP address for pprof/healthz |
| Service name | `main.go` | `hft-engine` | OTel `service.name` resource attribute |
| Service version | `main.go` | `0.1.0` | OTel `service.version` resource attribute |
| Signal ticker | `main.go` | `100 µs` | How often `runSignalGenerator` fires |
| Stats ticker | `main.go` | `5 s` | How often `runStatsReporter` logs stats |
| TWAP slices | `main.go` | `5` | Number of TWAP child orders |
| TWAP interval | `main.go` | `100 ms` | Time between TWAP slices |
| `NumWorkers` | `worker_pool.go` | `32` | Goroutines processing signals in parallel |
| `SignalBufferSize` | `worker_pool.go` | `65 536` | Capacity of the inbound signal channel |
| `ResultBufferSize` | `worker_pool.go` | `16 384` | Capacity of the outbound result channel |
| `WorkerTimeout` | `worker_pool.go` | `50 ms` | Per-signal context deadline |

---

## 13. Running & Building

### Prerequisites

- Go 1.22+ (the module declares `go 1.25.0`)

### Build

```bash
go build ./...
```

### Run

```bash
go run ./cmd/server
```

The server will start and begin printing structured log lines and OpenTelemetry span JSON to stdout. Every 5 seconds an engine stats line is printed:

```
time=... level=INFO msg="engine stats" processed=482301 errors=12 avg_latency_ms=1.823 queue_depth=0
```

### Endpoints

| Address | Protocol | Description |
|---|---|---|
| `:50051` | gRPC | `ExecutionService` — stream execution logs, query VWAP |
| `:6060/debug/pprof/` | HTTP | Go runtime profiling |
| `:6060/healthz` | HTTP | Liveness check, returns `200 ok` |

### Graceful shutdown

Send `SIGINT` (Ctrl-C) or `SIGTERM`. The engine will:
1. Stop the signal generator and stats reporter.
2. Gracefully stop the gRPC server (wait for in-flight RPCs).
3. Shut down the execution engine (drain queues, stop workers).
4. Shut down the debug server.
5. Flush and close the OpenTelemetry trace exporter.

---

## 14. Testing

```bash
go test ./...
```

Tests live in `internal/engine/engine_test.go` and `internal/algorithms/algorithms_test.go`.

### `TestWorkerPool_Submit`

Submits 100 signals to a 4-worker pool and asserts that all 100 results are received within 5 seconds and the `Processed` counter reflects at least 100.

### `TestExecutionEngine_SubscribeUnsubscribe`

Full integration test of the engine:
1. Creates an engine with `DefaultConfig`, the market order handler, and the simulated exchange adapters.
2. Subscribes a channel.
3. Submits a `BTC-USDT` signal with `Direction: 0` (market order path).
4. Asserts the correct symbol appears on the subscription channel within 3 seconds.
5. Calls `Unsubscribe` and verifies the channel is closed.

### `BenchmarkWorkerPool_Throughput`

Parallel benchmark that hammers the worker pool at maximum rate to measure raw signal throughput (signals/second). Run with:

```bash
go test -bench=BenchmarkWorkerPool_Throughput -benchtime=5s ./internal/engine/
```
