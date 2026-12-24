// Copyright 2026 Vasiliy Vdovin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package inverse is the requests of COIN-M futures to REST. Each makes one and
// waits for the reply; how to read it, what goes wrong, and those requests that
// USDⓈ-M futures have too are in package futures.
//
// Sizes are numbers of contracts, not of coins; Worth of a Symbol tells what a
// contract is worth. The terms of funding are in FundingTerms of package linear.
// The exchange has no risks and no insurance funds of this market.
package inverse

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/pequin/rscl"

	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/fetch/internal/futures"
	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/rest"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

const address = "https://dapi.binance.com"

// Config is what a Client is made of.
type Config struct {
	Set     *pool.Set     // of package limiter, the same as of linear: they share the limits
	Log     *slog.Logger  // nil: slog.Default
	Options []rscl.Option // a proxy, TLS

	url string // of a test
}

// Client makes the requests. It is safe for concurrent use. The first request
// to make is Symbols.
type Client struct{ *futures.Client }

// Symbol is a contract that is traded.
type Symbol = futures.Symbol

// Open makes a client. It connects with the first request.
func Open(cfg Config) *Client {
	if cfg.url == "" {
		cfg.url = address
	}
	m := futures.Market{Host: limiter.Inverse, URL: cfg.url, Path: "/dapi/v1/", Inverse: true}
	return &Client{futures.Open(m, cfg.Set, cfg.Log, cfg.Options)}
}

// OpenInterests is the open interest of the contracts of a pair, "BTCUSD", every
// 5 minutes, up to 500 points from a time on, or the last ones if it is 0; the
// oldest first. The exchange keeps them for 30 days.
//
// contract is Contract of a Symbol: "PERPETUAL", "CURRENT_QUARTER" or
// "NEXT_QUARTER". The exchange has no history of a contract by its own name: on
// the day of delivery the next quarter becomes the current one.
func (c *Client) OpenInterests(ctx context.Context, pair, contract string, from stamp.Time, limit int) ([]market.OpenInterest, error) {
	q, err := rest.Named("pair", pair)
	if err != nil {
		return nil, err
	}
	if contract == "" {
		return nil, fmt.Errorf("%w: no type of contracts", wire.ErrArgument)
	}
	q.Set("contractType", contract)
	return c.Client.OpenInterests(ctx, q, from, limit)
}

// Ratios is what part of the accounts or of the positions in a pair is long and
// short, in the same way. Long and Short may be less than 1 together. A point
// appears one to five minutes after its time.
func (c *Client) Ratios(ctx context.Context, kind market.RatioKind, pair string, from stamp.Time, limit int) ([]market.Ratio, error) {
	q, err := rest.Named("pair", pair)
	if err != nil {
		return nil, err
	}
	return c.Client.Ratios(ctx, kind, q, from, limit)
}

// Fundings is the payments of funding of a contract from a time on, up to 1000,
// or the last ones if it is 0; the oldest first.
func (c *Client) Fundings(ctx context.Context, symbol string, from stamp.Time, limit int) ([]market.Funding, error) {
	q, err := rest.Named("symbol", symbol)
	if err != nil {
		return nil, err
	}
	return c.Client.Fundings(ctx, q, from, limit)
}
