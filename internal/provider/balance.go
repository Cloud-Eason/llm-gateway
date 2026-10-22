package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/observability"
)

// BalancePoller periodically queries upstream account balances and exports them as metrics (DESIGN.md §15.2). Balances are for alerting only and play no part in key selection (§14.2).
// The response format is DeepSeek's GET /user/balance:
//
//	{"is_available": true, "balance_infos": [{"currency": "CNY", "total_balance": "110.00", ...}]}
//
// Keys appear in labels and logs only by key id; the secret is used only in the request header.
type BalancePoller struct {
	provider string
	url      string
	keys     []Key
	interval time.Duration
	client   *http.Client
	m        *observability.Metrics
	log      *slog.Logger
}

func NewBalancePoller(provider, url string, keys []Key, interval time.Duration, m *observability.Metrics, log *slog.Logger) *BalancePoller {
	return &BalancePoller{provider: provider, url: url, keys: keys, interval: interval,
		client: &http.Client{Timeout: 10 * time.Second}, m: m, log: log}
}

// Run queries once immediately, then once every interval, until ctx is done.
func (b *BalancePoller) Run(ctx context.Context) {
	t := time.NewTicker(b.interval)
	defer t.Stop()
	for {
		for _, k := range b.keys {
			if err := b.Poll(ctx, k); err != nil && ctx.Err() == nil {
				b.m.BalancePollFail.WithLabelValues(b.provider, k.ID).Inc()
				b.log.Warn("upstream balance poll failed", slog.String("provider", b.provider), slog.String("key_id", k.ID), slog.Any("err", err))
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Poll queries one key's balance and updates the metrics. On failure the previous value is kept.
func (b *BalancePoller) Poll(ctx context.Context, k Key) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+k.Secret)
	resp, err := b.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return fmt.Errorf("status %d", resp.StatusCode) // the response body is not logged: it may echo fragments of the key
	}
	var body struct {
		IsAvailable  bool `json:"is_available"`
		BalanceInfos []struct {
			Currency     string `json:"currency"`
			TotalBalance string `json:"total_balance"`
		} `json:"balance_infos"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&body); err != nil {
		return fmt.Errorf("decode balance: %w", err)
	}
	for _, info := range body.BalanceInfos {
		v, err := strconv.ParseFloat(info.TotalBalance, 64)
		if err != nil {
			return fmt.Errorf("parse balance %q: %w", info.TotalBalance, err)
		}
		b.m.UpstreamBalance.WithLabelValues(b.provider, k.ID, info.Currency).Set(v)
	}
	usable := 0.0
	if body.IsAvailable {
		usable = 1
	}
	b.m.UpstreamUsable.WithLabelValues(b.provider, k.ID).Set(usable)
	return nil
}
