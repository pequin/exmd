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

// Package query makes the requests to WS-API of Spot. It is a second way to what
// package fetch gets from REST, for when that does not work, and the only one to
// trades of the past.
//
// The limits are shared with REST: when they are used up, this way is closed as
// well.
//
// The errors are those of Client.Read of package wsapi. wire.ErrArgument is one
// that the exchange would refuse: it has not been asked.
package query

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/pequin/wscl"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/reply"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/binance/internal/wsapi"
	"github.com/pequin/exmd/internal/market"
)

// The times of Spot come in microseconds if asked for, as in the streams.
const address = "wss://ws-api.binance.com:443/ws-api/v3?timeUnit=MICROSECOND"

// large is for replies of megabytes, which come uncompressed.
const large = 15 * time.Second

// Config is what a Client is made of.
type Config struct {
	Set     *pool.Set     // of package limiter
	Log     *slog.Logger  // nil: slog.Default
	Options []wscl.Option // a proxy, TLS

	url string // of a test
}

// Client makes the requests. It is safe for concurrent use.
type Client struct {
	set *pool.Set
	api *wsapi.Client
}

// Open makes a client. It connects with the first request, and lets go of the
// connection after five minutes without any.
func Open(cfg Config) *Client {
	if cfg.url == "" {
		cfg.url = address
	}
	return &Client{cfg.Set, wsapi.New(wsapi.Config{Host: limiter.Query, URL: cfg.url, Set: cfg.Set, Log: cfg.Log, Options: cfg.Options})}
}

// Close closes the connection. Requests on their way fail.
func (c *Client) Close() { c.api.Close() }

// Symbol is a pair that is traded.
type Symbol = reply.Symbol

// Symbols is all pairs that are traded now. It tells the limiter what the limits
// are, too. Before the first one, of this package or of package fetch, all other
// requests return pool.ErrClosed.
func (c *Client) Symbols(ctx context.Context) ([]Symbol, error) {
	i, err := c.api.Read(ctx, wsapi.Request{
		Name: "exchangeInfo", Params: map[string]any{"symbolStatus": "TRADING", "showPermissionSets": false}, Timeout: large,
	}, reply.Info)
	if err != nil {
		return nil, err
	}
	if err := c.set.SetLimits(limiter.Query, i.Limits); err != nil {
		return nil, err
	}
	return i.Symbols, nil
}

// Book is the order book now, from 1 to 7500 levels of either side, as that of
// package fetch.
func (c *Client) Book(ctx context.Context, symbol string, levels int) (*market.Book, error) {
	if err := check(symbol, levels, reply.MaxLevels); err != nil {
		return nil, err
	}
	return c.api.Read(ctx, wsapi.Request{Name: "depth", Size: levels, Params: map[string]any{"symbol": symbol, "limit": levels}}, reply.Book(symbol, levels))
}

// Trades is the last trades of the order book, up to 1000, the oldest first.
func (c *Client) Trades(ctx context.Context, symbol string, limit int) ([]market.Trade, error) {
	if err := check(symbol, limit, reply.MaxTrades); err != nil {
		return nil, err
	}
	return c.api.List(ctx, wsapi.Request{Name: "trades.recent", Params: map[string]any{"symbol": symbol, "limit": limit}}, reply.Trade(symbol, market.Regular))
}

// Tickers is what has happened in the last 24 hours, of all pairs that are
// traded. Event is the end of the 24 hours.
func (c *Client) Tickers(ctx context.Context) ([]market.Ticker, error) {
	return c.api.List(ctx, wsapi.Request{Name: "ticker.24hr", Size: pool.All, Params: map[string]any{"type": "MINI", "symbolStatus": "TRADING"}, Timeout: large}, reply.Ticker)
}

// History is the trades of the order book from a number on, up to 1000, the
// oldest first. The exchange keeps two years; if from is older, they begin with
// the oldest that it has, so compare the numbers. If from is still to come, there
// are none.
func (c *Client) History(ctx context.Context, symbol string, from int64, limit int) ([]market.Trade, error) {
	return c.since(ctx, "trades.historical", symbol, from, limit, market.Regular)
}

// BlockTrades is the large deals made past the order book from a number on, up
// to 1000, the oldest first. The numbers of every symbol begin at 0, and there
// are so few that one request returns them all.
func (c *Client) BlockTrades(ctx context.Context, symbol string, from int64, limit int) ([]market.Trade, error) {
	return c.since(ctx, "blockTrades.historical", symbol, from, limit, market.Block)
}

func (c *Client) since(ctx context.Context, name, symbol string, from int64, limit int, kind market.TradeKind) ([]market.Trade, error) {
	if err := check(symbol, limit, reply.MaxTrades); err != nil {
		return nil, err
	}
	if from < 0 {
		return nil, fmt.Errorf("%w: from %d", wire.ErrArgument, from)
	}
	return c.api.List(ctx, wsapi.Request{Name: name, Params: map[string]any{"symbol": symbol, "fromId": from, "limit": limit}}, reply.Trade(symbol, kind))
}

func check(symbol string, limit, most int) error {
	if err := wire.Name("symbol", symbol); err != nil {
		return err
	}
	return wire.Limit(limit, most)
}
