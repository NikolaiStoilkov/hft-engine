package exchange

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"hft-engine/internal/assets"
)

type Adapter interface {
	SendOrder(ctx context.Context, report *assets.ExecutionReport) error
	Name() string
}

type SimulatedAdapter struct {
	name        string
	latency     time.Duration
	rejectRate  float64
	orderCount  atomic.Int64
	rejectCount atomic.Int64
}

func NewSimulatedAdapter(name string, latency time.Duration, rejectRate float64) *SimulatedAdapter {
	return &SimulatedAdapter{name: name, latency: latency, rejectRate: rejectRate}
}

func (a *SimulatedAdapter) Name() string { return a.name }

func (a *SimulatedAdapter) SendOrder(ctx context.Context, report *assets.ExecutionReport) error {
	select {
	case <-ctx.Done():
		return fmt.Errorf("%s: context cancelled before order send: %w", a.name, ctx.Err())
	case <-time.After(a.latency):
	}

	a.orderCount.Add(1)

	if a.rejectRate > 0 {
		n := a.orderCount.Load()
		if float64(n%100)/100.0 < a.rejectRate {
			a.rejectCount.Add(1)
			report.Status = assets.OrderStatusRejected
			return fmt.Errorf("%s: order %s rejected by exchange", a.name, report.OrderID)
		}
	}

	report.Status = assets.OrderStatusFilled
	slog.Debug("simulated order filled",
		"exchange", a.name,
		"order_id", report.OrderID,
		"symbol", report.Symbol,
		"qty", report.FilledQty,
		"price", report.AvgPrice,
	)
	return nil
}

func (a *SimulatedAdapter) Stats() (orders, rejections int64) {
	return a.orderCount.Load(), a.rejectCount.Load()
}

func DefaultAdapters() map[string]Adapter {
	return map[string]Adapter{
		"NYSE":    NewSimulatedAdapter("NYSE", 2*time.Millisecond, 0.01),
		"NASDAQ":  NewSimulatedAdapter("NASDAQ", 1500*time.Microsecond, 0.005),
		"BINANCE": NewSimulatedAdapter("BINANCE", 3*time.Millisecond, 0.02),
		"FOREX":   NewSimulatedAdapter("FOREX", 800*time.Microsecond, 0.001),
	}
}
