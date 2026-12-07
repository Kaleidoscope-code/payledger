package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

type GatewayStatus struct {
	OrderNo     string `json:"order_no"`
	Status      string `json:"status"` // PAID | UNPAID | CLOSED
	GatewayTxID string `json:"gateway_tx_id"`
	AmountCents int64  `json:"amount_cents"`
}

// PaymentGateway abstracts active order queries and batch settlement reconciliation.
type PaymentGateway interface {
	QueryOrder(ctx context.Context, orderNo string) (*GatewayStatus, error)
	ListSettlements(ctx context.Context) ([]GatewayStatus, error)
}

type HTTPPaymentGateway struct {
	baseURL string
	client  *http.Client
}

func NewHTTPPaymentGateway(baseURL string, timeout time.Duration) *HTTPPaymentGateway {
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	return &HTTPPaymentGateway{
		baseURL: baseURL,
		client:  &http.Client{Timeout: timeout},
	}
}

func (g *HTTPPaymentGateway) QueryOrder(ctx context.Context, orderNo string) (*GatewayStatus, error) {
	if g.baseURL == "" {
		return &GatewayStatus{OrderNo: orderNo, Status: "UNPAID"}, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/query/%s", g.baseURL, orderNo), nil)
	if err != nil {
		return nil, err
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return &GatewayStatus{OrderNo: orderNo, Status: "UNPAID"}, nil
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("gateway query status %d", resp.StatusCode)
	}
	var st GatewayStatus
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return nil, err
	}
	return &st, nil
}

func (g *HTTPPaymentGateway) ListSettlements(ctx context.Context) ([]GatewayStatus, error) {
	if g.baseURL == "" {
		return nil, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/settlements", g.baseURL), nil)
	if err != nil {
		return nil, err
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("gateway settlements status %d", resp.StatusCode)
	}
	var out struct {
		Items []GatewayStatus `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return out.Items, nil
}
