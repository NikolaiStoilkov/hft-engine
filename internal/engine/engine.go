package engine

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"hft-engine/internal/assets"
	"hft-engine/internal/exchange"
)

type AlgorithmRouter map[assets.ExecutionAlgo]SignalHandler

type ExecutionEngine struct {
	pool      *WorkerPool
	router    AlgorithmRouter
	exchanges map[string]exchange.Adapter
	tracer    trace.Tracer

	subsMu sync.RWMutex
	subs   []chan *assets.ExecutionReport

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func NewExecutionEngine(
	cfg Config,
	router AlgorithmRouter,
	exchanges map[string]exchange.Adapter,
) *ExecutionEngine {
	ctx, cancel := context.WithCancel(context.Background())

	eng := &ExecutionEngine{
		router:    router,
		exchanges: exchanges,
		tracer:    otel.Tracer("hft-engine/execution"),
		ctx:       ctx,
		cancel:    cancel,
	}

	eng.pool = NewWorkerPool(cfg, eng.dispatch)

	eng.wg.Add(1)
	go eng.resultFanOut()

	return eng
}

func (e *ExecutionEngine) Submit(sig assets.MarketSignal) error {
	return e.pool.Submit(sig)
}

func (e *ExecutionEngine) Subscribe(bufSize int) chan *assets.ExecutionReport {
	ch := make(chan *assets.ExecutionReport, bufSize)
	e.subsMu.Lock()
	e.subs = append(e.subs, ch)
	e.subsMu.Unlock()
	return ch
}

func (e *ExecutionEngine) Unsubscribe(ch chan *assets.ExecutionReport) {
	e.subsMu.Lock()
	defer e.subsMu.Unlock()
	for i, s := range e.subs {
		if s == ch {
			e.subs = append(e.subs[:i], e.subs[i+1:]...)
			close(ch)
			return
		}
	}
}

func (e *ExecutionEngine) Stats() PoolStats { return e.pool.Stats() }

func (e *ExecutionEngine) Shutdown() {
	e.cancel()
	e.pool.Shutdown()
	e.wg.Wait()
}

func (e *ExecutionEngine) dispatch(ctx context.Context, sig assets.MarketSignal) (*assets.ExecutionReport, error) {
	_, span := e.tracer.Start(ctx, "dispatch",
		trace.WithAttributes(
			attribute.String("symbol", sig.Symbol),
			attribute.String("exchange", sig.Exchange),
			attribute.String("asset_class", string(sig.AssetClass)),
		),
	)
	defer span.End()

	algo := assets.AlgoMarket
	if len(e.router) > 0 {
		if sig.Direction > 0 || sig.Direction < 0 {
			algo = assets.AlgoVWAP
		}
	}

	handler, ok := e.router[algo]
	if !ok {
		return nil, fmt.Errorf("no handler registered for algo %s", algo)
	}

	report, err := handler(ctx, sig)
	if err != nil {
		span.RecordError(err)
		return nil, err
	}

	adapter, ok := e.exchanges[sig.Exchange]
	if !ok {
		slog.Warn("unknown exchange, using default", "exchange", sig.Exchange)
		return report, nil
	}

	if err := adapter.SendOrder(ctx, report); err != nil {
		span.RecordError(err)
		return nil, fmt.Errorf("exchange %s: %w", sig.Exchange, err)
	}

	return report, nil
}

func (e *ExecutionEngine) resultFanOut() {
	defer e.wg.Done()

	for report := range e.pool.Results() {
		e.subsMu.RLock()
		for _, ch := range e.subs {
			select {
			case ch <- report:
			default:
			}
		}
		e.subsMu.RUnlock()
	}

	e.subsMu.Lock()
	for _, ch := range e.subs {
		close(ch)
	}
	e.subs = nil
	e.subsMu.Unlock()
}

func MarketOrderHandler(_ context.Context, sig assets.MarketSignal) (*assets.ExecutionReport, error) {
	now := time.Now()
	return &assets.ExecutionReport{
		Order: assets.Order{
			OrderID:    fmt.Sprintf("MKT-%d", now.UnixNano()),
			Symbol:     sig.Symbol,
			AssetClass: sig.AssetClass,
			Exchange:   sig.Exchange,
			Side:       assets.OrderSideBuy,
			Quantity:   sig.Volume,
			Algo:       assets.AlgoMarket,
			CreatedAt:  now,
		},
		FilledQty:  sig.Volume,
		AvgPrice:   sig.Price,
		VWAP:       sig.Price,
		Status:     assets.OrderStatusFilled,
		ExecutedAt: now,
		Latency:    time.Since(sig.ReceivedAt),
	}, nil
}
