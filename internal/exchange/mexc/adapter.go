package mexc

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"hft-engine/internal/assets"
	innerexchange "hft-engine/internal/exchange"
)

type Adapter struct {
	client      *Client
	orderCount  atomic.Int64
	fillCount   atomic.Int64
	rejectCount atomic.Int64
}

func NewAdapter(apiKey, secretKey string) *Adapter {
	return &Adapter{client: NewClient(apiKey, secretKey)}
}

func NewAdapterWithBaseURL(apiKey, secretKey, baseURL string) *Adapter {
	return &Adapter{client: NewClientWithBaseURL(apiKey, secretKey, baseURL)}
}

func (a *Adapter) Name() string { return "MEXC" }

func (a *Adapter) SendOrder(ctx context.Context, report *assets.ExecutionReport) error {
	a.orderCount.Add(1)

	mexcSym := normalizeSymbol(report.Symbol)
	side := toMexcSide(report.Side)
	orderType, limitPrice := toMexcOrderType(report.Algo, report.AvgPrice)
	clientID := fmt.Sprintf("hft-%s-%d", mexcSym, time.Now().UnixNano())

	req := PlaceOrderRequest{
		Symbol:           mexcSym,
		Side:             side,
		Type:             orderType,
		Quantity:         formatQty(report.FilledQty),
		Price:            limitPrice,
		NewClientOrderID: clientID,
	}

	resp, err := a.client.PlaceOrder(ctx, req)
	if err != nil {
		a.rejectCount.Add(1)
		report.Status = assets.OrderStatusRejected
		slog.Warn("mexc: order rejected",
			"symbol", report.Symbol,
			"side", report.Side,
			"qty", report.FilledQty,
			"err", err,
		)
		return fmt.Errorf("mexc SendOrder: %w", err)
	}

	report.OrderID = resp.OrderID
	report.Status = mapOrderStatus(resp.Status)
	if qty, err := strconv.ParseFloat(resp.ExecutedQty, 64); err == nil && qty > 0 {
		report.FilledQty = qty
	}
	if p, err := strconv.ParseFloat(resp.Price, 64); err == nil && p > 0 {
		report.AvgPrice = p
	}

	a.fillCount.Add(1)
	slog.Debug("mexc: order placed",
		"exchange_order_id", resp.OrderID,
		"symbol", report.Symbol,
		"side", resp.Side,
		"type", resp.Type,
		"status", resp.Status,
		"filled_qty", resp.ExecutedQty,
		"price", resp.Price,
	)
	return nil
}

func (a *Adapter) Stats() (orders, fills, rejections int64) {
	return a.orderCount.Load(), a.fillCount.Load(), a.rejectCount.Load()
}

func normalizeSymbol(s string) string {
	s = strings.ReplaceAll(s, "-", "")
	s = strings.ReplaceAll(s, "/", "")
	return strings.ToUpper(s)
}

func toMexcSide(side assets.OrderSide) OrderSide {
	if side == assets.OrderSideSell {
		return SideSell
	}
	return SideBuy
}

func toMexcOrderType(algo assets.ExecutionAlgo, avgPrice float64) (OrderType, string) {
	if algo == assets.AlgoVWAP && avgPrice > 0 {
		return TypeLimit, formatPrice(avgPrice)
	}
	return TypeMarket, ""
}

func mapOrderStatus(s OrderStatus) assets.OrderStatus {
	switch s {
	case StatusFilled:
		return assets.OrderStatusFilled
	case StatusPartiallyFilled:
		return assets.OrderStatusPartial
	case StatusCanceled:
		return assets.OrderStatusCanceled
	case StatusNew:
		return assets.OrderStatusPending
	default:
		return assets.OrderStatusRejected
	}
}

func formatQty(qty float64) string {
	return strconv.FormatFloat(qty, 'f', 8, 64)
}

func formatPrice(price float64) string {
	switch {
	case price >= 1000:
		return strconv.FormatFloat(price, 'f', 2, 64)
	case price >= 1:
		return strconv.FormatFloat(price, 'f', 4, 64)
	default:
		return strconv.FormatFloat(price, 'f', 8, 64)
	}
}

var _ innerexchange.Adapter = (*Adapter)(nil)
