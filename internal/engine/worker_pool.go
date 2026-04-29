package engine

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"hft-engine/internal/assets"
)

type SignalHandler func(ctx context.Context, sig assets.MarketSignal) (*assets.ExecutionReport, error)

type Config struct {
	NumWorkers       int
	SignalBufferSize  int
	ResultBufferSize  int
	WorkerTimeout    time.Duration
}

func DefaultConfig() Config {
	return Config{
		NumWorkers:       32,
		SignalBufferSize: 65_536,
		ResultBufferSize: 16_384,
		WorkerTimeout:    50 * time.Millisecond,
	}
}

type WorkerPool struct {
	cfg     Config
	handler SignalHandler

	signalCh chan assets.MarketSignal
	resultCh chan *assets.ExecutionReport

	processed  atomic.Int64
	errors     atomic.Int64
	totalLatNs atomic.Int64

	wg     sync.WaitGroup
	cancel context.CancelFunc
	once   sync.Once
}

func NewWorkerPool(cfg Config, handler SignalHandler) *WorkerPool {
	ctx, cancel := context.WithCancel(context.Background())

	wp := &WorkerPool{
		cfg:      cfg,
		handler:  handler,
		signalCh: make(chan assets.MarketSignal, cfg.SignalBufferSize),
		resultCh: make(chan *assets.ExecutionReport, cfg.ResultBufferSize),
		cancel:   cancel,
	}

	for i := range cfg.NumWorkers {
		wp.wg.Add(1)
		go wp.runWorker(ctx, i)
	}

	slog.Info("worker pool started",
		"workers", cfg.NumWorkers,
		"signal_buffer", cfg.SignalBufferSize,
	)
	return wp
}

func (wp *WorkerPool) Submit(sig assets.MarketSignal) error {
	select {
	case wp.signalCh <- sig:
		return nil
	default:
		wp.errors.Add(1)
		return fmt.Errorf("signal channel full: dropped signal for %s", sig.Symbol)
	}
}

func (wp *WorkerPool) Results() <-chan *assets.ExecutionReport {
	return wp.resultCh
}

func (wp *WorkerPool) Stats() PoolStats {
	p := wp.processed.Load()
	var avgLatMs float64
	if p > 0 {
		avgLatMs = float64(wp.totalLatNs.Load()) / float64(p) / 1e6
	}
	return PoolStats{
		Processed:    p,
		Errors:       wp.errors.Load(),
		AvgLatencyMs: avgLatMs,
		QueueDepth:   int64(len(wp.signalCh)),
	}
}

func (wp *WorkerPool) Shutdown() {
	wp.once.Do(func() {
		close(wp.signalCh)
		wp.wg.Wait()
		close(wp.resultCh)
		slog.Info("worker pool stopped", "stats", wp.Stats())
	})
}

func (wp *WorkerPool) runWorker(ctx context.Context, id int) {
	defer wp.wg.Done()

	for sig := range wp.signalCh {
		start := time.Now()

		sigCtx, cancel := context.WithTimeout(ctx, wp.cfg.WorkerTimeout)
		report, err := wp.handler(sigCtx, sig)
		cancel()

		lat := time.Since(start).Nanoseconds()
		wp.totalLatNs.Add(lat)
		wp.processed.Add(1)

		if err != nil {
			wp.errors.Add(1)
			slog.Debug("worker handler error",
				"worker_id", id,
				"symbol", sig.Symbol,
				"err", err,
			)
			continue
		}

		select {
		case wp.resultCh <- report:
		default:
			slog.Warn("result channel full, dropping report",
				"symbol", sig.Symbol,
				"order_id", report.OrderID,
			)
		}
	}
}

type PoolStats struct {
	Processed    int64
	Errors       int64
	AvgLatencyMs float64
	QueueDepth   int64
}

func (s PoolStats) String() string {
	return fmt.Sprintf(
		"processed=%d errors=%d avg_lat=%.3fms queue=%d",
		s.Processed, s.Errors, s.AvgLatencyMs, s.QueueDepth,
	)
}

