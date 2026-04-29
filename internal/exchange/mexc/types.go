package mexc

import "fmt"

type OrderSide string

const (
	SideBuy  OrderSide = "BUY"
	SideSell OrderSide = "SELL"
)

type OrderType string

const (
	TypeMarket     OrderType = "MARKET"
	TypeLimit      OrderType = "LIMIT"
	TypeLimitMaker OrderType = "LIMIT_MAKER"
)

type TimeInForce string

const (
	GTC TimeInForce = "GTC"
	IOC TimeInForce = "IOC"
	FOK TimeInForce = "FOK"
)

type OrderStatus string

const (
	StatusNew             OrderStatus = "NEW"
	StatusFilled          OrderStatus = "FILLED"
	StatusPartiallyFilled OrderStatus = "PARTIALLY_FILLED"
	StatusCanceled        OrderStatus = "CANCELED"
)

type PlaceOrderRequest struct {
	Symbol           string
	Side             OrderSide
	Type             OrderType
	Quantity         string
	Price            string
	TimeInForce      TimeInForce
	NewClientOrderID string
}

type PlaceOrderResponse struct {
	Symbol             string      `json:"symbol"`
	OrderID            string      `json:"orderId"`
	ClientOrderID      string      `json:"clientOrderId"`
	TransactTime       int64       `json:"transactTime"`
	Price              string      `json:"price"`
	OrigQty            string      `json:"origQty"`
	ExecutedQty        string      `json:"executedQty"`
	CumulativeQuoteQty string      `json:"cummulativeQuoteQty"`
	Status             OrderStatus `json:"status"`
	Type               OrderType   `json:"type"`
	Side               OrderSide   `json:"side"`
}

type APIError struct {
	Code    int    `json:"code"`
	Message string `json:"msg"`
}

func (e *APIError) Error() string {
	return fmt.Sprintf("MEXC API error %d: %s", e.Code, e.Message)
}

type WsPingMsg struct {
	Method string `json:"method"`
}

type WsSubscribeMsg struct {
	Method string   `json:"method"`
	Params []string `json:"params"`
}

type WsMiniTickerData struct {
	Symbol    string `json:"s"`
	LastPrice string `json:"p"`
	High24h   string `json:"h"`
	Low24h    string `json:"l"`
	Volume24h string `json:"v"`
	QuoteVol  string `json:"q"`
}

type WsMiniTickerMsg struct {
	Channel   string           `json:"c"`
	Data      WsMiniTickerData `json:"d"`
	Timestamp int64            `json:"t"`
}

type WsTradeEntry struct {
	Price     string `json:"p"`
	Quantity  string `json:"v"`
	Side      int    `json:"S"`
	Timestamp int64  `json:"t"`
}

type WsTradeData struct {
	Deals []WsTradeEntry `json:"deals"`
}

type WsTradeMsg struct {
	Channel   string      `json:"c"`
	Data      WsTradeData `json:"d"`
	Timestamp int64       `json:"t"`
}
