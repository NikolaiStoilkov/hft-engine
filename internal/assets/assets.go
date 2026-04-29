package assets

import "time"

type AssetClass string

const (
	AssetClassStock  AssetClass = "STOCK"
	AssetClassCrypto AssetClass = "CRYPTO"
	AssetClassForex  AssetClass = "FOREX"
)

type StockMeta struct {
	ISIN     string
	Exchange string
	Sector   string
}

type CryptoMeta struct {
	BaseCurrency  string
	QuoteCurrency string
	Network       string
}

type ForexMeta struct {
	BaseCurrency  string
	QuoteCurrency string
	PipValue      float64
}

type Instrument[M StockMeta | CryptoMeta | ForexMeta] struct {
	Symbol     string
	AssetClass AssetClass
	Meta       M
}

type MarketSignal struct {
	SignalID    string
	Symbol      string
	AssetClass  AssetClass
	Exchange    string
	Price       float64
	Volume      float64
	ReceivedAt  time.Time
	Direction   int8
}

type OrderSide string

const (
	OrderSideBuy  OrderSide = "BUY"
	OrderSideSell OrderSide = "SELL"
)

type OrderStatus string

const (
	OrderStatusPending  OrderStatus = "PENDING"
	OrderStatusFilled   OrderStatus = "FILLED"
	OrderStatusPartial  OrderStatus = "PARTIAL"
	OrderStatusRejected OrderStatus = "REJECTED"
	OrderStatusCanceled OrderStatus = "CANCELED"
)

type ExecutionAlgo string

const (
	AlgoVWAP   ExecutionAlgo = "VWAP"
	AlgoTWAP   ExecutionAlgo = "TWAP"
	AlgoMarket ExecutionAlgo = "MARKET"
)

type Order struct {
	OrderID    string
	Symbol     string
	AssetClass AssetClass
	Exchange   string
	Side       OrderSide
	Quantity   float64
	LimitPrice float64
	Algo       ExecutionAlgo
	CreatedAt  time.Time
}

type ExecutionReport struct {
	Order
	FilledQty  float64
	AvgPrice   float64
	VWAP       float64
	Status     OrderStatus
	ExecutedAt time.Time
	Latency    time.Duration
}
