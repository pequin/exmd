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

// Package query makes the requests to WS-API of futures. Its limit is not shared
// with REST, so it works when that of package fetch is used up.
//
// Of all that the exchange has, only the order book is there. It gives those of
// COIN-M futures over the same address as those of USDⓈ-M futures. That is not in
// its documentation, so package fetch must be asked if it refuses.
//
// The errors are those of Client.Read of package wsapi. wire.ErrArgument is one
// that the exchange would refuse: it has not been asked.
package query

import (
	"context"
	"log/slog"

	"github.com/pequin/wscl"

	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/reply"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/binance/internal/wsapi"
	"github.com/pequin/exmd/internal/market"
)

const address = "wss://ws-fapi.binance.com/ws-fapi/v1"

// Config is what a Client is made of.
type Config struct {
	Set     *pool.Set     // of package limiter
	Log     *slog.Logger  // nil: slog.Default
	Options []wscl.Option // a proxy, TLS

	URL string // of a test
}

// Client makes the requests. It is safe for concurrent use.
type Client struct{ api *wsapi.Client }

// Open makes a client. It connects with the first request, and lets go of the
// connection after five minutes without any.
func Open(cfg Config) *Client {
	if cfg.URL == "" {
		cfg.URL = address
	}
	return &Client{wsapi.New(wsapi.Config{Host: limiter.LinearQuery, URL: cfg.URL, Set: cfg.Set, Log: cfg.Log, Options: cfg.Options, Limits: true})}
}

// Connect makes a connection. The first one tells the limiter what the limits are:
// until then Set.Spare waits, but not a request, which connects by itself.
func (c *Client) Connect(ctx context.Context) error { return c.api.Connect(ctx) }

// Close closes the connection. Requests on their way fail.
func (c *Client) Close() { c.api.Close() }

// Book is the order book of a contract now, of USDⓈ-M futures or of COIN-M
// futures, levels of either side: 5, 10, 20, 50, 100, 500 or 1000. It is the same
// as that of package fetch, and Diffs of package stream go on from it.
func (c *Client) Book(ctx context.Context, symbol string, levels int) (*market.Book, error) {
	if err := wire.Name("symbol", symbol); err != nil {
		return nil, err
	}
	if err := reply.Levels(levels); err != nil {
		return nil, err
	}
	return c.api.Read(ctx, wsapi.Request{Name: "depth", Size: levels, Params: map[string]any{"symbol": symbol, "limit": levels}}, reply.Book(symbol, levels))
}
