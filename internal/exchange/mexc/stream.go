package mexc

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"hft-engine/internal/assets"
)

const (
	wsURL          = "wss://wss.mexc.com/ws"
	pingInterval   = 20 * time.Second
	readDeadline   = 60 * time.Second
	reconnectDelay = 3 * time.Second
)

type StreamConfig struct {
	Symbols    []string
	AssetClass assets.AssetClass
	Exchange   string
	OnSignal   func(assets.MarketSignal)
}

type Stream struct {
	cfg        StreamConfig
	lastPrices sync.Map
}

func NewStream(cfg StreamConfig) *Stream {
	return &Stream{cfg: cfg}
}

func (s *Stream) Run(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		if err := s.connect(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("mexc stream: disconnected, reconnecting",
				"err", err, "delay", reconnectDelay)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(reconnectDelay):
		}
	}
}

func (s *Stream) connect(ctx context.Context) error {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}

	var closeOnce sync.Once
	closeConn := func() { closeOnce.Do(func() { conn.Close() }) }
	go func() { <-ctx.Done(); closeConn() }()
	defer closeConn()

	slog.Info("mexc stream: connected", "symbols", s.cfg.Symbols)

	var wmu sync.Mutex
	write := func(v any) error {
		wmu.Lock()
		defer wmu.Unlock()
		return conn.WriteJSON(v)
	}

	params := make([]string, 0, len(s.cfg.Symbols)*2)
	for _, sym := range s.cfg.Symbols {
		params = append(params,
			"spot@public.deals.v3.api@"+sym,
			"spot@public.miniTicker.v3.api@"+sym,
		)
	}
	if err := write(WsSubscribeMsg{Method: "SUBSCRIPTION", Params: params}); err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}

	go func() {
		t := time.NewTicker(pingInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if err := write(WsPingMsg{Method: "PING"}); err != nil {
					slog.Debug("mexc stream: ping error", "err", err)
					return
				}
			}
		}
	}()

	conn.SetReadDeadline(time.Now().Add(readDeadline))
	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("read: %w", err)
		}
		conn.SetReadDeadline(time.Now().Add(readDeadline))
		s.handleMessage(raw)
	}
}

func (s *Stream) handleMessage(raw []byte) {
	var probe struct {
		Channel string `json:"c"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil || probe.Channel == "" {
		return
	}
	switch {
	case strings.Contains(probe.Channel, "deals"):
		s.handleDeals(raw)
	case strings.Contains(probe.Channel, "miniTicker"):
		s.handleMiniTicker(raw)
	}
}

func (s *Stream) handleDeals(raw []byte) {
	var msg WsTradeMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		slog.Debug("mexc stream: unmarshal deals failed", "err", err)
		return
	}
	sym := extractSymbolFromChannel(msg.Channel)
	for _, deal := range msg.Data.Deals {
		price, err := strconv.ParseFloat(deal.Price, 64)
		if err != nil || price <= 0 {
			continue
		}
		vol, _ := strconv.ParseFloat(deal.Quantity, 64)

		dir := int8(0)
		switch deal.Side {
		case 1:
			dir = 1
		case 2:
			dir = -1
		}

		ts := time.Now()
		if deal.Timestamp > 0 {
			ts = time.UnixMilli(deal.Timestamp)
		}

		s.emit(assets.MarketSignal{
			Symbol:     denormalizeSymbol(sym),
			AssetClass: s.cfg.AssetClass,
			Exchange:   s.cfg.Exchange,
			Price:      price,
			Volume:     vol,
			ReceivedAt: ts,
			Direction:  dir,
		})
	}
}

func (s *Stream) handleMiniTicker(raw []byte) {
	var msg WsMiniTickerMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		slog.Debug("mexc stream: unmarshal miniTicker failed", "err", err)
		return
	}
	price, err := strconv.ParseFloat(msg.Data.LastPrice, 64)
	if err != nil || price <= 0 {
		return
	}
	vol, _ := strconv.ParseFloat(msg.Data.Volume24h, 64)

	sym := msg.Data.Symbol
	dir := int8(0)
	if prev, ok := s.lastPrices.Load(sym); ok {
		switch pf := prev.(float64); {
		case price > pf:
			dir = 1
		case price < pf:
			dir = -1
		}
	}
	s.lastPrices.Store(sym, price)

	ts := time.Now()
	if msg.Timestamp > 0 {
		ts = time.UnixMilli(msg.Timestamp)
	}

	s.emit(assets.MarketSignal{
		Symbol:     denormalizeSymbol(sym),
		AssetClass: s.cfg.AssetClass,
		Exchange:   s.cfg.Exchange,
		Price:      price,
		Volume:     vol / 86400,
		ReceivedAt: ts,
		Direction:  dir,
	})
}

func (s *Stream) emit(sig assets.MarketSignal) {
	if s.cfg.OnSignal != nil {
		s.cfg.OnSignal(sig)
	}
}

func denormalizeSymbol(s string) string {
	for _, quote := range []string{"USDT", "USDC", "BUSD", "BTC", "ETH", "BNB", "USD"} {
		if strings.HasSuffix(s, quote) {
			if base := s[:len(s)-len(quote)]; base != "" {
				return base + "-" + quote
			}
		}
	}
	return s
}

func extractSymbolFromChannel(channel string) string {
	if i := strings.LastIndex(channel, "@"); i >= 0 {
		return channel[i+1:]
	}
	return channel
}
