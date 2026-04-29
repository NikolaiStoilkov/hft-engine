package engine_test

import (
	"context"
	"testing"
	"time"

	"hft-engine/internal/assets"
	"hft-engine/internal/engine"
	"hft-engine/internal/exchange"
)

func nopHandler(_ context.Context, sig assets.MarketSignal) (*assets.ExecutionReport, error) {
	now := time.Now()
	return &assets.ExecutionReport{
		Order: assets.Order{
			OrderID:    "TEST-1",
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

func TestWorkerPool_Submit(t *testing.T) {
	cfg := engine.Config{
		NumWorkers:       4,
		SignalBufferSize: 256,
		ResultBufferSize: 256,
		WorkerTimeout:    100 * time.Millisecond,
	}
	wp := engine.NewWorkerPool(cfg, nopHandler)
	defer wp.Shutdown()

	const n = 100

	received := make(chan struct{}, n)
	go func() {
		for range wp.Results() {
			received <- struct{}{}
		}
	}()

	for i := 0; i < n; i++ {
		sig := assets.MarketSignal{
			Symbol:     "AAPL",
			Exchange:   "NASDAQ",
			AssetClass: assets.AssetClassStock,
			Price:      175.0,
			Volume:     1.0,
			ReceivedAt: time.Now(),
		}
		if err := wp.Submit(sig); err != nil {
			t.Fatalf("Submit error: %v", err)
		}
	}

	timeout := time.After(5 * time.Second)
	got := 0
	for got < n {
		select {
		case <-timeout:
			t.Fatalf("timed out waiting for results, received=%d", got)
		case <-received:
			got++
		}
	}

	stats := wp.Stats()
	if stats.Processed < n {
		t.Fatalf("expected at least %d processed, got %d", n, stats.Processed)
	}
}

func TestExecutionEngine_SubscribeUnsubscribe(t *testing.T) {
	cfg := engine.DefaultConfig()
	router := engine.AlgorithmRouter{
		assets.AlgoMarket: engine.MarketOrderHandler,
		assets.AlgoVWAP:   nopHandler,
	}
	adapters := exchange.DefaultAdapters()
	eng := engine.NewExecutionEngine(cfg, router, adapters)
	defer eng.Shutdown()

	ch := eng.Subscribe(64)

	sig := assets.MarketSignal{
		Symbol:     "BTC-USDT",
		Exchange:   "SIM",
		AssetClass: assets.AssetClassCrypto,
		Price:      60000,
		Volume:     0.5,
		ReceivedAt: time.Now(),
		Direction:  0,
	}
	if err := eng.Submit(sig); err != nil {
		t.Fatalf("Submit: %v", err)
	}

	select {
	case report := <-ch:
		if report.Symbol != "BTC-USDT" {
			t.Fatalf("unexpected symbol: %s", report.Symbol)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for execution report")
	}

	eng.Unsubscribe(ch)
}

func BenchmarkWorkerPool_Throughput(b *testing.B) {
	cfg := engine.DefaultConfig()
	wp := engine.NewWorkerPool(cfg, nopHandler)
	defer wp.Shutdown()

	sig := assets.MarketSignal{
		Symbol:     "MSFT",
		Exchange:   "NASDAQ",
		AssetClass: assets.AssetClassStock,
		Price:      380,
		Volume:     1,
		ReceivedAt: time.Now(),
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = wp.Submit(sig)
		}
	})
}
