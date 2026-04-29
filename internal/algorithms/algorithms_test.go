package algorithms_test

import (
	"context"
	"testing"
	"time"

	"hft-engine/internal/algorithms"
	"hft-engine/internal/assets"
)

func TestVWAPTracker_SingleSymbol(t *testing.T) {
	tracker := algorithms.NewVWAPTracker()

	tracker.Record("AAPL", 10, 2)
	tracker.Record("AAPL", 20, 3)

	got := tracker.VWAP("AAPL")
	if got != 16.0 {
		t.Fatalf("expected VWAP 16.0, got %.4f", got)
	}
}

func TestVWAPTracker_UnknownSymbol(t *testing.T) {
	tracker := algorithms.NewVWAPTracker()
	if v := tracker.VWAP("UNKNOWN"); v != 0 {
		t.Fatalf("expected 0 for unknown symbol, got %.4f", v)
	}
}

func TestVWAPTracker_Snapshot(t *testing.T) {
	tracker := algorithms.NewVWAPTracker()
	tracker.Record("BTC-USDT", 60000, 1.5)
	tracker.Record("BTC-USDT", 61000, 0.5)

	snap, ok := tracker.Snapshot("BTC-USDT")
	if !ok {
		t.Fatal("expected snapshot to exist")
	}
	if snap.VWAP != 60250 {
		t.Fatalf("VWAP mismatch: expected 60250 got %.4f", snap.VWAP)
	}
	if snap.TradeCount != 2 {
		t.Fatalf("TradeCount mismatch: expected 2 got %d", snap.TradeCount)
	}
	if snap.TotalVolume != 2.0 {
		t.Fatalf("TotalVolume mismatch: expected 2.0 got %.4f", snap.TotalVolume)
	}
}

func TestVWAPTracker_ConcurrentSafety(t *testing.T) {
	tracker := algorithms.NewVWAPTracker()
	done := make(chan struct{})

	for i := 0; i < 50; i++ {
		go func() {
			for j := 0; j < 200; j++ {
				tracker.Record("MSFT", float64(j+1), 1)
			}
		}()
		go func() {
			for j := 0; j < 200; j++ {
				_ = tracker.VWAP("MSFT")
			}
		}()
	}
	close(done)
}

func TestVWAPHandler_Fill(t *testing.T) {
	tracker := algorithms.NewVWAPTracker()
	handler := algorithms.VWAPHandler(tracker)

	sig := assets.MarketSignal{
		Symbol:     "ETH-USDT",
		AssetClass: assets.AssetClassCrypto,
		Exchange:   "BINANCE",
		Price:      3000,
		Volume:     2.5,
		ReceivedAt: time.Now(),
		Direction:  1,
	}

	report, err := handler(context.Background(), sig)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if report.Status != assets.OrderStatusFilled {
		t.Fatalf("expected FILLED, got %s", report.Status)
	}
	if report.Algo != assets.AlgoVWAP {
		t.Fatalf("expected AlgoVWAP, got %s", report.Algo)
	}
	if report.Side != assets.OrderSideBuy {
		t.Fatalf("expected BUY, got %s", report.Side)
	}
}

func TestVWAPHandler_SellSide(t *testing.T) {
	tracker := algorithms.NewVWAPTracker()
	handler := algorithms.VWAPHandler(tracker)

	sig := assets.MarketSignal{
		Symbol:     "TSLA",
		AssetClass: assets.AssetClassStock,
		Exchange:   "NYSE",
		Price:      200,
		Volume:     10,
		ReceivedAt: time.Now(),
		Direction:  -1,
	}
	report, err := handler(context.Background(), sig)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if report.Side != assets.OrderSideSell {
		t.Fatalf("expected SELL, got %s", report.Side)
	}
}

func TestVWAPHandler_InvalidVolume(t *testing.T) {
	tracker := algorithms.NewVWAPTracker()
	handler := algorithms.VWAPHandler(tracker)

	sig := assets.MarketSignal{Symbol: "X", Volume: 0}
	_, err := handler(context.Background(), sig)
	if err == nil {
		t.Fatal("expected error for zero volume, got nil")
	}
}

func TestTWAPHandler_FirstSlice(t *testing.T) {
	cfg := algorithms.TWAPConfig{Slices: 4, Interval: 0}
	handler := algorithms.TWAPHandler(cfg)

	sig := assets.MarketSignal{
		Symbol:     "AAPL",
		AssetClass: assets.AssetClassStock,
		Exchange:   "NASDAQ",
		Price:      170,
		Volume:     400,
		ReceivedAt: time.Now(),
		Direction:  1,
	}

	report, err := handler(context.Background(), sig)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if report.Algo != assets.AlgoTWAP {
		t.Fatalf("expected AlgoTWAP, got %s", report.Algo)
	}
}
