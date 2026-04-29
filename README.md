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
15. [MEXC Live Trading Integration](#15-mexc-live-trading-integration)
    - 15.1 [Overview](#151-overview)
    - 15.2 [Types — `types.go`](#152-types--typesgo)
    - 15.3 [REST Client — `client.go`](#153-rest-client--clientgo)
    - 15.4 [Exchange Adapter — `adapter.go`](#154-exchange-adapter--adaptergo)
    - 15.5 [WebSocket Market-Data Stream — `stream.go`](#155-websocket-market-data-stream--streamgo)
    - 15.6 [Wiring in `main.go`](#156-wiring-in-maingo)
    - 15.7 [End-to-End MEXC Signal Lifecycle](#157-end-to-end-mexc-signal-lifecycle)
16. [Testing](#16-testing)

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

## 15. MEXC Live Trading Integration

---

### 15.1 Overview

The `internal/exchange/mexc` package replaces the simulated exchange adapters and the random signal generator with real market connectivity when MEXC API credentials are provided. It consists of four files that together form a complete bridge between the engine and the MEXC Spot v3 API:

```
internal/exchange/mexc/
├── types.go    — all REST and WebSocket message types
├── client.go   — authenticated HTTP REST client
├── adapter.go  — exchange.Adapter implementation (order execution)
└── stream.go   — WebSocket market-data stream (signal source)
```

When active, **live MEXC trade events replace the random signal generator** as the source of `MarketSignal` values, and **real orders are placed on MEXC** instead of going to a simulated adapter. Everything else in the pipeline — worker pool, algorithm routing, VWAP/TWAP handlers, fan-out, gRPC streaming — is completely unchanged.

---

### 15.2 Types — `types.go`

All shared data structures for the MEXC API are declared here. The file is split into two sections.

**REST types**

| Type | Values / Fields | Purpose |
|---|---|---|
| `OrderSide` | `BUY`, `SELL` | Which direction an order is placed |
| `OrderType` | `MARKET`, `LIMIT`, `LIMIT_MAKER` | Execution model: immediate fill vs. resting book order |
| `TimeInForce` | `GTC`, `IOC`, `FOK` | How long a LIMIT order stays alive |
| `OrderStatus` | `NEW`, `FILLED`, `PARTIALLY_FILLED`, `CANCELED` | Lifecycle states returned by MEXC |
| `PlaceOrderRequest` | `Symbol`, `Side`, `Type`, `Quantity` (string), `Price` (string), `TimeInForce`, `NewClientOrderID` | Parameters sent to `POST /api/v3/order`. `Quantity` and `Price` are strings — not floats — to preserve exact decimal representation and avoid floating-point drift on the wire |
| `PlaceOrderResponse` | `OrderID`, `ExecutedQty`, `Price`, `Status`, … | JSON response body from MEXC after order placement |
| `APIError` | `Code int`, `Message string` | Structured MEXC error; implements the `error` interface as `"MEXC API error <code>: <msg>"` |

**WebSocket types**

| Type | Channel / Purpose |
|---|---|
| `WsPingMsg` | Sent every 20 s to keep the connection alive (`{"method":"PING"}`) |
| `WsSubscribeMsg` | Sent once after connect to subscribe to channels (`{"method":"SUBSCRIPTION","params":[…]}`) |
| `WsMiniTickerData` / `WsMiniTickerMsg` | Periodic price summary per symbol: last price, 24 h high/low, base and quote volume |
| `WsTradeEntry` / `WsTradeData` / `WsTradeMsg` | Individual matched trades: price, quantity, taker side (1=BUY, 2=SELL), timestamp |

---

### 15.3 REST Client — `client.go`

`Client` wraps `net/http` and handles all authentication boilerplate so higher layers deal only with typed request/response objects.

#### MEXC Authentication Protocol

Every signed endpoint requires three things:

1. **`X-MEXC-APIKEY` header** — the raw API key.
2. **`timestamp` query parameter** — current Unix milliseconds (`time.Now().UnixMilli()`).
3. **`signature` query parameter** — `HMAC-SHA256(secretKey, url_encoded_params)` encoded as a lowercase hex string.

The signature is computed over the **full sorted query string** (excluding the `signature` key itself). `url.Values.Encode()` sorts keys alphabetically, which matches MEXC's requirement exactly.

**Signing order in code:**
```
params.Set("timestamp", now)
params.Set("signature", c.sign(params))   // sign() evaluates params BEFORE
                                           // "signature" is added — correct
```
Go's argument evaluation order guarantees `c.sign(params)` runs before `params.Set` modifies the map, so the signed payload never contains the `signature` key.

#### `PlaceOrder(ctx, req) (*PlaceOrderResponse, error)`

1. Builds `url.Values` from all `PlaceOrderRequest` fields.
2. Conditionally adds `price` and `timeInForce` (only for LIMIT orders).
3. Adds `recvWindow=5000` — the tolerance window (ms) MEXC allows between the request timestamp and its server clock.
4. Signs and appends `signature`.
5. Sends `POST https://api.mexc.com/api/v3/order?<all params>` with `X-MEXC-APIKEY` header.
6. On HTTP 200: deserialises `PlaceOrderResponse`.
7. On non-200: tries to deserialise `APIError`; falls back to a plain `fmt.Errorf` with the raw body and status code.

`NewClientWithBaseURL` allows pointing at a stub server for integration tests — the `MEXC_BASE_URL` environment variable in `main.go` feeds this path.

---

### 15.4 Exchange Adapter — `adapter.go`

`Adapter` implements the `exchange.Adapter` interface and routes execution reports produced by the algorithm layer to the MEXC REST API.

#### Algorithm → MEXC Order Type Mapping

| Internal algo | MEXC order type | Reason |
|---|---|---|
| `AlgoMarket` | `MARKET` | No price preference; fills immediately at the best available bid/ask |
| `AlgoVWAP` | `LIMIT` at VWAP price (GTC) | The algorithm has computed a target price — a limit order lets the exchange rest the order at that level rather than crossing at the spread |
| `AlgoTWAP` | `MARKET` | TWAP already controls timing externally by scheduling slices; each slice is executed as a market order for maximum fill certainty |

#### `SendOrder(ctx, report)` — step by step

1. **Symbol normalisation** — converts `"BTC-USDT"` → `"BTCUSDT"` by stripping hyphens and slashes and uppercasing.
2. **Side mapping** — `assets.OrderSideSell` → `SideSell`; everything else → `SideBuy`.
3. **Order type** — `toMexcOrderType` checks `report.Algo` and `report.AvgPrice` to produce `(OrderType, priceString)`.
4. **Idempotency key** — `NewClientOrderID` is set to `"hft-<SYMBOL>-<UnixNano>"`, giving MEXC a unique key it can use to deduplicate retried requests.
5. **Quantity serialisation** — `formatQty` formats the float64 to 8 decimal places (MEXC's precision requirement for most pairs).
6. **Price serialisation** — `formatPrice` uses adaptive precision:
   - `price >= 1000` → 2 decimal places (e.g. BTC at $65 000.00)
   - `price >= 1`    → 4 decimal places (e.g. ETH at $3 200.0000)
   - `price < 1`     → 8 decimal places (e.g. sub-dollar tokens)
7. **REST call** — delegates to `client.PlaceOrder(ctx, req)`.
8. **Report mutation** — on success, overwrites `report.OrderID`, `report.Status`, `report.FilledQty`, and `report.AvgPrice` with the exchange-confirmed values. On failure, sets `report.Status = REJECTED` and returns the error.

All three counters (`orderCount`, `fillCount`, `rejectCount`) are `atomic.Int64` — lock-free, hot-path safe.

The line `var _ innerexchange.Adapter = (*Adapter)(nil)` is a compile-time assertion that `*Adapter` fully satisfies the `exchange.Adapter` interface. If `SendOrder` or `Name` ever drifts out of sync with the interface definition, the build fails immediately.

---

### 15.5 WebSocket Market-Data Stream — `stream.go`

`Stream` connects to `wss://wss.mexc.com/ws`, subscribes to live market data, and converts each event into a `MarketSignal` that is submitted directly to the engine.

#### Channel subscriptions (per symbol)

| Channel pattern | Data provided | Used for |
|---|---|---|
| `spot@public.deals.v3.api@<SYM>` | Individual matched trades: price, base-asset qty, taker side (1=BUY / 2=SELL), Unix-ms timestamp | Primary signal source — provides real per-trade price and volume for accurate VWAP accumulation and directional signals |
| `spot@public.miniTicker.v3.api@<SYM>` | Periodic price summary: last price, 24 h high/low, 24 h base/quote volume | Heartbeat fallback — emits a signal when no individual trades arrive for a symbol, keeping the VWAP tracker and stats reporter alive |

#### Connection lifecycle inside `connect(ctx)`

**Step 1 — Dial**
`websocket.DefaultDialer.DialContext(ctx, wsURL, nil)` opens a TLS WebSocket to MEXC. If the context is already cancelled, the dial returns immediately.

**Step 2 — Context-aware close**
A dedicate goroutine (`go func() { <-ctx.Done(); closeConn() }()`) closes the connection the moment the context is cancelled. Closing the connection makes the blocking `conn.ReadMessage()` call in the read loop return with an error, which is then identified as a graceful shutdown by checking `ctx.Err()`. `sync.Once` prevents double-close panics if `closeConn` is called by both the deferred path and the goroutine.

**Step 3 — Write mutex**
`gorilla/websocket` allows exactly one concurrent writer. Both the initial subscription message and the periodic ping goroutine write to the same connection, so a `sync.Mutex` (`wmu`) serialises all writes via a local `write(v any) error` closure.

**Step 4 — Subscribe**
Sends one `WsSubscribeMsg` with all channel strings:
```json
{
  "method": "SUBSCRIPTION",
  "params": [
    "spot@public.deals.v3.api@BTCUSDT",
    "spot@public.miniTicker.v3.api@BTCUSDT",
    "spot@public.deals.v3.api@ETHUSDT",
    "spot@public.miniTicker.v3.api@ETHUSDT"
  ]
}
```

**Step 5 — Ping goroutine**
MEXC does not use the WebSocket protocol-level ping frame. Instead, it requires an application-level `{"method":"PING"}` message every ~20 s or the server closes the connection. A dedicated goroutine ticks every `pingInterval = 20 s` and sends the ping via the write mutex. It exits when `ctx.Done()` fires.

**Step 6 — Read loop**
```
conn.SetReadDeadline(now + 60 s)
loop:
    raw = conn.ReadMessage()        ← blocks
    conn.SetReadDeadline(now + 60 s) ← reset on each message
    handleMessage(raw)
```
The 60 s read deadline catches silent disconnections where the TCP connection drops without a FIN (e.g. NAT timeout). Because MEXC sends pings/data at least every 20 s, the 60 s window is generous enough to never fire under normal conditions.

#### Message routing — `handleMessage`

First deserialises only the `"c"` (channel) field of the raw JSON frame. If the channel is empty (ACK to subscribe, PONG to ping, malformed frame) the message is silently discarded. Otherwise it routes:

- channel contains `"deals"` → `handleDeals`
- channel contains `"miniTicker"` → `handleMiniTicker`

#### `handleDeals` — signal generation from trades

For each `WsTradeEntry` in the batch:
1. Parses `Price` and `Quantity` from strings to `float64`. Skips the entry on parse error or zero/negative price.
2. Converts `Side` (`1`/`2`) to `Direction` (`+1`/`-1`). `Side=1` means a BUY aggressor crossed the spread — typically bullish price pressure. `Side=2` means a SELL aggressor — typically bearish.
3. Uses the exchange-provided `Timestamp` (Unix ms) as `ReceivedAt` when available, falls back to `time.Now()`.
4. Calls `emit` → `OnSignal(sig)` → `eng.Submit(sig)` (non-blocking).

#### `handleMiniTicker` — heartbeat signals

1. Parses `LastPrice`. Skips if invalid.
2. Computes `Direction` by comparing `LastPrice` to the previous tick stored in `s.lastPrices` (`sync.Map`, keyed by MEXC symbol string). Up → `+1`, down → `-1`, unchanged → `0`. Stores the new price.
3. Volume is `24hVolume / 86 400` — a rough per-second estimate used for VWAP weighting when no deal-level data is available.

#### `denormalizeSymbol`

MEXC sends symbols without separators (`"BTCUSDT"`), but the engine's internal representation uses `"BTC-USDT"`. The function checks known quote-currency suffixes longest-first (`USDT`, `USDC`, `BUSD`, `BTC`, `ETH`, `BNB`, `USD`) to avoid ambiguous splits (e.g. `"BTCETH"` must not be mistaken as `"BTC-ETH"` if `BTC` is checked before `ETH`).

#### Reconnection

`Run` wraps `connect` in an infinite retry loop. After any `connect` error, it logs a warning and waits `reconnectDelay = 3 s` before the next dial. When the context is cancelled, `connect` returns `nil` (not an error) and `Run` exits cleanly.

---

### 15.6 Wiring in `main.go`

Three environment variables control MEXC behaviour at startup:

| Variable | Required | Description |
|---|---|---|
| `MEXC_API_KEY` | Yes (for live) | MEXC API key — read-only or spot-trading permission required |
| `MEXC_SECRET_KEY` | Yes (for live) | MEXC secret key used for HMAC signing |
| `MEXC_BASE_URL` | No | Overrides `https://api.mexc.com` (e.g. local stub for testing) |

**Startup logic:**

```
↓ adapters := exchange.DefaultAdapters()   (NYSE, NASDAQ, BINANCE, FOREX)

if MEXC_API_KEY + MEXC_SECRET_KEY set:
    adapters["MEXC"] = mexc.NewAdapter(...)
    log: "MEXC live trading adapter registered"

↓ engine created with all adapters (simulated + MEXC)

if mexcEnabled:
    stream = mexc.NewStream({Symbols: ["BTCUSDT","ETHUSDT"], Exchange: "MEXC", ...})
    go stream.Run(ctx)          ← replaces runSignalGenerator
else:
    go runSignalGenerator(ctx, eng)
go runStatsReporter(ctx, eng)
```

When MEXC is enabled:
- Signal flow: `MEXC WebSocket deals/miniTicker` → `Stream.OnSignal` → `eng.Submit` → worker pool → `dispatch` → VWAP/Market handler → `adapters["MEXC"].SendOrder` → `client.PlaceOrder` → **real MEXC order**
- The simulated adapters (`NYSE`, `NASDAQ`, `BINANCE`, `FOREX`) remain registered but will only be used if a signal comes in with one of those exchange names — which won't happen while the MEXC stream is the sole signal source.

When MEXC is **not** enabled, the codebase behaves identically to the original: random signal generator + simulated exchange adapters. No configuration change is required to go back to simulation mode.

---

### 15.7 End-to-End MEXC Signal Lifecycle

```
[MEXC WebSocket  wss://wss.mexc.com/ws]
     │  spot@public.deals.v3.api@BTCUSDT
     │  {"c":"...deals...@BTCUSDT","d":{"deals":[{"p":"65000.50","v":"0.001","S":1,"t":1714401234567}]}}
     ▼
stream.handleDeals
  Parses price=65000.50, vol=0.001, side=1 → Direction=+1
  Builds MarketSignal{Symbol:"BTC-USDT", Exchange:"MEXC", Price:65000.50,
                      Volume:0.001, Direction:+1, ReceivedAt:UnixMilli(t)}
     │
     ▼
eng.Submit(sig)
  Non-blocking → pool.signalCh (cap 65 536)
     │
     ▼  (one of 32 workers)
engine.dispatch
  Direction=+1 != 0 → AlgoVWAP
  VWAPHandler: records price×volume, computes running VWAP
  Returns ExecutionReport{Algo:VWAP, AvgPrice:<current VWAP>, Side:BUY, ...}
     │
  exchanges["MEXC"] found → adapter.SendOrder(ctx, report)
     │
     ▼
mexc.Adapter.SendOrder
  normalizeSymbol("BTC-USDT") → "BTCUSDT"
  toMexcOrderType(VWAP, 65001.23) → (LIMIT, "65001.23")
  formatQty(0.001) → "0.00100000"
  PlaceOrderRequest{Symbol:"BTCUSDT", Side:BUY, Type:LIMIT,
                    Quantity:"0.00100000", Price:"65001.23",
                    NewClientOrderID:"hft-BTCUSDT-<ns>"}
     │
     ▼
mexc.Client.PlaceOrder
  params: symbol=BTCUSDT&side=BUY&type=LIMIT&quantity=0.00100000
          &price=65001.23&timeInForce=GTC&newClientOrderId=hft-...
          &recvWindow=5000&timestamp=<UnixMilli>
  sign(params) → HMAC-SHA256(secretKey, sorted_query_string)
  POST https://api.mexc.com/api/v3/order?<params>&signature=<hex>
  Header: X-MEXC-APIKEY: <apiKey>
     │
     ▼  MEXC responds: {"orderId":"123456","status":"FILLED","executedQty":"0.00100000",...}
  report.OrderID = "123456"
  report.Status  = FILLED
  report.FilledQty = 0.001
     │
     ▼
engine.resultFanOut
  Sends *ExecutionReport to all subscriber channels
     │
     ▼
grpcserver.SubscribeExecutionLogs
  Converts report → pb.ExecutionLog{OrderId:"123456", Symbol:"BTC-USDT",
                                     Algo:"VWAP", Status:"FILLED", ...}
  stream.Send(log) → delivered to gRPC client
```

---

## 16. Testing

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
