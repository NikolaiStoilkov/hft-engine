package main

import (
	"context"
	"log/slog"
	"math/rand"
	"os"
	"os/signal"
	"syscall"
	"time"

	"hft-engine/internal/algorithms"
	"hft-engine/internal/assets"
	"hft-engine/internal/engine"
	"hft-engine/internal/exchange"
	"hft-engine/internal/monitoring"
	"hft-engine/pkg/grpcserver"
)

const (
	grpcAddr  = ":50051"
	debugAddr = ":6060"
	service   = "hft-engine"
	version   = "0.1.0"
)

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	})))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	tel, err := monitoring.NewTelemetry(ctx, service, version)
	if err != nil {
		slog.Error("failed to initialise telemetry", "err", err)
		os.Exit(1)
	}
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := tel.Shutdown(shutCtx); err != nil {
			slog.Error("telemetry shutdown error", "err", err)
		}
	}()

	debugSrv := monitoring.NewDebugServer(debugAddr)
	debugSrv.Start()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = debugSrv.Shutdown(shutCtx)
	}()

	adapters := exchange.DefaultAdapters()

	tracker := algorithms.NewVWAPTracker()

	router := engine.AlgorithmRouter{
		assets.AlgoMarket: engine.MarketOrderHandler,
		assets.AlgoVWAP:   algorithms.VWAPHandler(tracker),
		assets.AlgoTWAP: algorithms.TWAPHandler(algorithms.TWAPConfig{
			Slices:   5,
			Interval: 100 * time.Millisecond,
		}),
	}

	eng := engine.NewExecutionEngine(engine.DefaultConfig(), router, adapters)
	defer eng.Shutdown()

	srv := grpcserver.New(eng, tracker)
	go func() {
		if err := srv.Serve(grpcAddr); err != nil {
			slog.Error("gRPC server error", "err", err)
		}
	}()
	defer srv.GracefulStop()

	go runSignalGenerator(ctx, eng)
	go runStatsReporter(ctx, eng)

	slog.Info("HFT engine running",
		"grpc", grpcAddr,
		"debug", debugAddr,
	)

	<-ctx.Done()
	slog.Info("shutdown signal received")
}

var demoSymbols = []struct {
	symbol     string
	exchange   string
	assetClass assets.AssetClass
}{
	{"AAPL", "NASDAQ", assets.AssetClassStock},
	{"MSFT", "NASDAQ", assets.AssetClassStock},
	{"TSLA", "NYSE", assets.AssetClassStock},
	{"BTC-USDT", "BINANCE", assets.AssetClassCrypto},
	{"ETH-USDT", "BINANCE", assets.AssetClassCrypto},
	{"EUR-USD", "FOREX", assets.AssetClassForex},
}

func runSignalGenerator(ctx context.Context, eng *engine.ExecutionEngine) {
	ticker := time.NewTicker(100 * time.Microsecond)
	defer ticker.Stop()

	prices := map[string]float64{
		"AAPL": 175.0, "MSFT": 380.0, "TSLA": 210.0,
		"BTC-USDT": 65000.0, "ETH-USDT": 3200.0, "EUR-USD": 1.085,
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sym := demoSymbols[rand.Intn(len(demoSymbols))]
			price := prices[sym.symbol]
			price *= 1 + (rand.Float64()-0.5)*0.0002
			prices[sym.symbol] = price

			dir := int8(rand.Intn(3) - 1)
			sig := assets.MarketSignal{
				Symbol:     sym.symbol,
				AssetClass: sym.assetClass,
				Exchange:   sym.exchange,
				Price:      price,
				Volume:     rand.Float64()*10 + 0.1,
				ReceivedAt: time.Now(),
				Direction:  dir,
			}
			if err := eng.Submit(sig); err != nil {
				time.Sleep(time.Millisecond)
			}
		}
	}
}

func runStatsReporter(ctx context.Context, eng *engine.ExecutionEngine) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s := eng.Stats()
			slog.Info("engine stats",
				"processed", s.Processed,
				"errors", s.Errors,
				"avg_latency_ms", s.AvgLatencyMs,
				"queue_depth", s.QueueDepth,
			)
		}
	}
}
