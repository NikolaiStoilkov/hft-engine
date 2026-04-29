package mexc

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

const (
	DefaultBaseURL = "https://api.mexc.com"
	pathOrder      = "/api/v3/order"
	recvWindow     = "5000"
)

type Client struct {
	apiKey    string
	secretKey string
	baseURL   string
	http      *http.Client
}

func NewClient(apiKey, secretKey string) *Client {
	return NewClientWithBaseURL(apiKey, secretKey, DefaultBaseURL)
}

func NewClientWithBaseURL(apiKey, secretKey, baseURL string) *Client {
	return &Client{
		apiKey:    apiKey,
		secretKey: secretKey,
		baseURL:   baseURL,
		http:      &http.Client{Timeout: 10 * time.Second},
	}
}

func (c *Client) sign(params url.Values) string {
	mac := hmac.New(sha256.New, []byte(c.secretKey))
	mac.Write([]byte(params.Encode()))
	return hex.EncodeToString(mac.Sum(nil))
}

func (c *Client) PlaceOrder(ctx context.Context, req PlaceOrderRequest) (*PlaceOrderResponse, error) {
	params := url.Values{}
	params.Set("symbol", req.Symbol)
	params.Set("side", string(req.Side))
	params.Set("type", string(req.Type))
	params.Set("quantity", req.Quantity)

	if req.Price != "" {
		params.Set("price", req.Price)
		tif := req.TimeInForce
		if tif == "" {
			tif = GTC
		}
		params.Set("timeInForce", string(tif))
	}
	if req.NewClientOrderID != "" {
		params.Set("newClientOrderId", req.NewClientOrderID)
	}
	params.Set("recvWindow", recvWindow)
	params.Set("timestamp", strconv.FormatInt(time.Now().UnixMilli(), 10))
	params.Set("signature", c.sign(params))

	target := c.baseURL + pathOrder + "?" + params.Encode()

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, target, nil)
	if err != nil {
		return nil, fmt.Errorf("mexc client: build request: %w", err)
	}
	httpReq.Header.Set("X-MEXC-APIKEY", c.apiKey)
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("mexc client: http send: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("mexc client: read body: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		var apiErr APIError
		if jsonErr := json.Unmarshal(body, &apiErr); jsonErr == nil && apiErr.Code != 0 {
			return nil, &apiErr
		}
		return nil, fmt.Errorf("mexc client: HTTP %d: %s", resp.StatusCode, string(body))
	}

	var result PlaceOrderResponse
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, fmt.Errorf("mexc client: decode response: %w", err)
	}
	return &result, nil
}
