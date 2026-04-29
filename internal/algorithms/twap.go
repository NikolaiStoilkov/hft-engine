package algorithms

import (
	"context"
	"fmt"
	"sync"
	"time"

	"hft-engine/internal/assets"
)

type TWAPConfig struct {
	Slices   int
	Interval time.Duration
}

func DefaultTWAPConfig() TWAPConfig {
	return TWAPConfig{
		Slices:   10,
		Interval: 30 * time.Second,
	}
}

type twapSchedule struct {
	mu           sync.Mutex
	symbol       string
	totalQty     float64
	sliceQty     float64
	slicesFilled int
	totalSlices  int
	interval     time.Duration
	startPrice   float64
	sumPrice     float64
	lastSliceAt  time.Time
}

func newTWAPSchedule(sig assets.MarketSignal, cfg TWAPConfig) *twapSchedule {
	return &twapSchedule{
		symbol:      sig.Symbol,
		totalQty:    sig.Volume,
		sliceQty:    sig.Volume / float64(cfg.Slices),
		totalSlices: cfg.Slices,
		interval:    cfg.Interval,
		startPrice:  sig.Price,
		lastSliceAt: time.Now(),
	}
}

func (s *twapSchedule) nextSlice(currentPrice float64) (qty float64, avgPrice float64, done bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if time.Since(s.lastSliceAt) < s.interval {
		return 0, 0, false
	}
	if s.slicesFilled >= s.totalSlices {
		return 0, 0, true
	}

	remaining := s.totalSlices - s.slicesFilled
	sliceQty := s.sliceQty
	if remaining == 1 {
		sliceQty = s.totalQty - float64(s.slicesFilled)*s.sliceQty
	}

	s.sumPrice += currentPrice
	s.slicesFilled++
	s.lastSliceAt = time.Now()

	avg := s.sumPrice / float64(s.slicesFilled)
	done = s.slicesFilled >= s.totalSlices
	_ = sliceQty
	return sliceQty, avg, done
}

func TWAPHandler(cfg TWAPConfig) func(ctx context.Context, sig assets.MarketSignal) (*assets.ExecutionReport, error) {
	var (
		mu        sync.Mutex
		schedules = make(map[string]*twapSchedule)
	)

	return func(ctx context.Context, sig assets.MarketSignal) (*assets.ExecutionReport, error) {
		if sig.Volume <= 0 {
			return nil, fmt.Errorf("twap: invalid volume %.4f for %s", sig.Volume, sig.Symbol)
		}

		mu.Lock()
		sched, exists := schedules[sig.Symbol]
		if !exists || sched.slicesFilled >= sched.totalSlices {
			sched = newTWAPSchedule(sig, cfg)
			schedules[sig.Symbol] = sched
		}
		mu.Unlock()

		qty, avgPrice, done := sched.nextSlice(sig.Price)
		if qty == 0 && !done {
			now := time.Now()
			return &assets.ExecutionReport{
				Order: assets.Order{
					OrderID:    fmt.Sprintf("TWAP-%s-%d", sig.Symbol, now.UnixNano()),
					Symbol:     sig.Symbol,
					AssetClass: sig.AssetClass,
					Exchange:   sig.Exchange,
					Side:       sideFromDirection(sig.Direction),
					Quantity:   sched.sliceQty,
					Algo:       assets.AlgoTWAP,
					CreatedAt:  now,
				},
				Status:     assets.OrderStatusPending,
				ExecutedAt: now,
				Latency:    time.Since(sig.ReceivedAt),
			}, nil
		}

		status := assets.OrderStatusPartial
		if done {
			status = assets.OrderStatusFilled
		}

		now := time.Now()
		return &assets.ExecutionReport{
			Order: assets.Order{
				OrderID:    fmt.Sprintf("TWAP-%s-%d", sig.Symbol, now.UnixNano()),
				Symbol:     sig.Symbol,
				AssetClass: sig.AssetClass,
				Exchange:   sig.Exchange,
				Side:       sideFromDirection(sig.Direction),
				Quantity:   sig.Volume,
				Algo:       assets.AlgoTWAP,
				CreatedAt:  now,
			},
			FilledQty:  qty,
			AvgPrice:   avgPrice,
			VWAP:       avgPrice,
			Status:     status,
			ExecutedAt: now,
			Latency:    time.Since(sig.ReceivedAt),
		}, nil
	}
}

func sideFromDirection(d int8) assets.OrderSide {
	if d < 0 {
		return assets.OrderSideSell
	}
	return assets.OrderSideBuy
}
