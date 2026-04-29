package algorithms

import (
	"context"
	"fmt"
	"sync"
	"time"

	"hft-engine/internal/assets"
)

type vwapBucket struct {
	mu          sync.Mutex
	totalValue  float64
	totalVolume float64
	tradeCount  int64
}

func (b *vwapBucket) update(price, volume float64) {
	b.mu.Lock()
	b.totalValue += price * volume
	b.totalVolume += volume
	b.tradeCount++
	b.mu.Unlock()
}

func (b *vwapBucket) vwap() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.totalVolume == 0 {
		return 0
	}
	return b.totalValue / b.totalVolume
}

func (b *vwapBucket) snapshot() (vwap, totalVolume, totalValue float64, tradeCount int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.totalVolume > 0 {
		vwap = b.totalValue / b.totalVolume
	}
	return vwap, b.totalVolume, b.totalValue, b.tradeCount
}

type VWAPSnapshot struct {
	Symbol      string
	VWAP        float64
	TotalVolume float64
	TotalValue  float64
	TradeCount  int64
}

type VWAPTracker struct {
	mu      sync.RWMutex
	buckets map[string]*vwapBucket
}

func NewVWAPTracker() *VWAPTracker {
	return &VWAPTracker{buckets: make(map[string]*vwapBucket)}
}

func (t *VWAPTracker) Record(symbol string, price, volume float64) {
	t.mu.RLock()
	b, ok := t.buckets[symbol]
	t.mu.RUnlock()

	if !ok {
		t.mu.Lock()
		if b, ok = t.buckets[symbol]; !ok {
			b = &vwapBucket{}
			t.buckets[symbol] = b
		}
		t.mu.Unlock()
	}

	b.update(price, volume)
}

func (t *VWAPTracker) VWAP(symbol string) float64 {
	t.mu.RLock()
	b, ok := t.buckets[symbol]
	t.mu.RUnlock()
	if !ok {
		return 0
	}
	return b.vwap()
}

func (t *VWAPTracker) Snapshot(symbol string) (VWAPSnapshot, bool) {
	t.mu.RLock()
	b, ok := t.buckets[symbol]
	t.mu.RUnlock()
	if !ok {
		return VWAPSnapshot{}, false
	}
	vwap, vol, val, cnt := b.snapshot()
	return VWAPSnapshot{
		Symbol:      symbol,
		VWAP:        vwap,
		TotalVolume: vol,
		TotalValue:  val,
		TradeCount:  cnt,
	}, true
}

func (t *VWAPTracker) AllSnapshots() []VWAPSnapshot {
	t.mu.RLock()
	symbols := make([]string, 0, len(t.buckets))
	for s := range t.buckets {
		symbols = append(symbols, s)
	}
	t.mu.RUnlock()

	out := make([]VWAPSnapshot, 0, len(symbols))
	for _, s := range symbols {
		if snap, ok := t.Snapshot(s); ok {
			out = append(out, snap)
		}
	}
	return out
}

func VWAPHandler(tracker *VWAPTracker) func(ctx context.Context, sig assets.MarketSignal) (*assets.ExecutionReport, error) {
	return func(ctx context.Context, sig assets.MarketSignal) (*assets.ExecutionReport, error) {
		if sig.Volume <= 0 {
			return nil, fmt.Errorf("vwap: invalid volume %.4f for %s", sig.Volume, sig.Symbol)
		}

		tracker.Record(sig.Symbol, sig.Price, sig.Volume)
		currentVWAP := tracker.VWAP(sig.Symbol)
		if currentVWAP == 0 {
			currentVWAP = sig.Price
		}

		side := assets.OrderSideBuy
		if sig.Direction < 0 {
			side = assets.OrderSideSell
		}

		now := time.Now()
		return &assets.ExecutionReport{
			Order: assets.Order{
				OrderID:    fmt.Sprintf("VWAP-%s-%d", sig.Symbol, now.UnixNano()),
				Symbol:     sig.Symbol,
				AssetClass: sig.AssetClass,
				Exchange:   sig.Exchange,
				Side:       side,
				Quantity:   sig.Volume,
				Algo:       assets.AlgoVWAP,
				CreatedAt:  now,
			},
			FilledQty:  sig.Volume,
			AvgPrice:   currentVWAP,
			VWAP:       currentVWAP,
			Status:     assets.OrderStatusFilled,
			ExecutedAt: now,
			Latency:    time.Since(sig.ReceivedAt),
		}, nil
	}
}
