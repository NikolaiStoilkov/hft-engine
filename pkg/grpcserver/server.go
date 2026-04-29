package grpcserver

import (
	"context"
	"log/slog"
	"net"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"hft-engine/internal/algorithms"
	"hft-engine/internal/assets"
	"hft-engine/internal/engine"
	pb "hft-engine/pkg/proto/execution"
)

type Server struct {
	pb.UnimplementedExecutionServiceServer

	eng     *engine.ExecutionEngine
	tracker *algorithms.VWAPTracker

	grpcSrv *grpc.Server

	mu sync.WaitGroup
}

func New(eng *engine.ExecutionEngine, tracker *algorithms.VWAPTracker, opts ...grpc.ServerOption) *Server {
	s := &Server{
		eng:     eng,
		tracker: tracker,
		grpcSrv: grpc.NewServer(opts...),
	}
	pb.RegisterExecutionServiceServer(s.grpcSrv, s)
	return s
}

func (s *Server) Serve(addr string) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	slog.Info("gRPC server listening", "addr", addr)
	return s.grpcSrv.Serve(lis)
}

func (s *Server) GracefulStop() {
	s.grpcSrv.GracefulStop()
	s.mu.Wait()
}

func (s *Server) SubscribeExecutionLogs(req *pb.SubscribeRequest, stream grpc.ServerStreamingServer[pb.ExecutionLog]) error {
	slog.Info("new execution log subscriber",
		"client_id", req.GetClientId(),
		"symbols", req.GetSymbols(),
	)

	filter := buildFilter(req.GetSymbols())

	ch := s.eng.Subscribe(256)
	defer s.eng.Unsubscribe(ch)

	s.mu.Add(1)
	defer s.mu.Done()

	ctx := stream.Context()
	for {
		select {
		case <-ctx.Done():
			slog.Info("client disconnected", "client_id", req.GetClientId())
			return nil

		case report, ok := <-ch:
			if !ok {
				return nil
			}
			if !filter(report.Symbol) {
				continue
			}
			log := reportToProto(report)
			if err := stream.Send(log); err != nil {
				slog.Warn("stream send error", "err", err, "client_id", req.GetClientId())
				return err
			}
		}
	}
}

func (s *Server) GetVWAP(_ context.Context, req *pb.VWAPRequest) (*pb.VWAPResponse, error) {
	sym := strings.TrimSpace(req.GetSymbol())
	if sym == "" {
		return nil, status.Error(codes.InvalidArgument, "symbol must not be empty")
	}

	snap, ok := s.tracker.Snapshot(sym)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "no VWAP data for symbol %q", sym)
	}

	return &pb.VWAPResponse{
		Symbol:      snap.Symbol,
		Vwap:        snap.VWAP,
		TotalVolume: snap.TotalVolume,
		TotalValue:  snap.TotalValue,
		TradeCount:  snap.TradeCount,
	}, nil
}

func buildFilter(symbols []string) func(string) bool {
	if len(symbols) == 0 {
		return func(string) bool { return true }
	}
	set := make(map[string]struct{}, len(symbols))
	for _, s := range symbols {
		set[strings.ToUpper(strings.TrimSpace(s))] = struct{}{}
	}
	return func(sym string) bool {
		_, ok := set[strings.ToUpper(sym)]
		return ok
	}
}

func reportToProto(r *assets.ExecutionReport) *pb.ExecutionLog {
	return &pb.ExecutionLog{
		OrderId:    r.OrderID,
		Symbol:     r.Symbol,
		AssetClass: string(r.AssetClass),
		Quantity:   r.FilledQty,
		Price:      r.AvgPrice,
		Vwap:       r.VWAP,
		Status:     string(r.Status),
		Timestamp:  r.ExecutedAt.UnixNano(),
		Exchange:   r.Exchange,
		Algo:       string(r.Algo),
	}
}
