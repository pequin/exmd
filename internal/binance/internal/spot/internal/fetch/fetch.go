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

// Package fetch is the requests of Spot to REST. Every method makes one and
// waits for the reply; it returns what the exchange has said, in the types of
// package market. When to ask for what is up to the caller.
//
// The errors are those of Client.Read of package rest. rest.ErrArgument is one
// that the exchange would refuse: it has not been asked.
package fetch

import (
	"context"
	"log/slog"
	"slices"

	"github.com/pequin/dnum"
	"github.com/pequin/rscl"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/rest"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/market"
)

const address = "https://data-api.binance.vision"

// Config is what a Client is made of.
type Config struct {
	Set     *pool.Set     // of package limiter
	Log     *slog.Logger  // nil: slog.Default
	Options []rscl.Option // a proxy, TLS

	url string // of a test
}

// Client makes the requests. It is safe for concurrent use. The first request
// to make is Symbols.
type Client struct {
	set  *pool.Set
	rest *rest.Client
}

// Open makes a client. It connects with the first request.
func Open(cfg Config) *Client {
	if cfg.url == "" {
		cfg.url = address
	}
	// The times of Spot come in microseconds if asked for, as in the streams.
	options := slices.Concat([]rscl.Option{rscl.Header("X-MBX-TIME-UNIT", "MICROSECOND")}, cfg.Options)
	return &Client{cfg.Set, rest.New(rest.Config{Host: limiter.REST, URL: cfg.url, Set: cfg.Set, Log: cfg.Log, Options: options})}
}

// Close closes the connections. Requests on their way fail.
func (c *Client) Close() { c.rest.Close() }

func request(name string, size int, q *rscl.Query) rest.Request {
	return rest.Request{Name: name, Size: size, Path: "/api/v3/" + name, Query: q}
}

// Symbol is a pair that is traded.
type Symbol struct {
	Symbol      string // "BTCUSDT"
	Status      string // "TRADING"
	Base, Quote string

	// How many decimal places there may be. The steps are something else.
	BasePrecision, QuotePrecision, QuoteAssetPrecision int
	BaseCommissionPrecision, QuoteCommissionPrecision  int

	PriceStep, SizeStep dnum.Decimal // prices and sizes are multiples of these
	Orders              []string     // the types of orders: "LIMIT", "MARKET"
}

type info struct {
	windows []pool.Window
	symbols []Symbol
}

// Symbols is all pairs that are traded now. It tells the limiter what the limits
// are, too: before the first one all other requests return pool.ErrClosed.
func (c *Client) Symbols(ctx context.Context) ([]Symbol, error) {
	q := new(rscl.Query).Set("symbolStatus", "TRADING").Set("showPermissionSets", "false")
	i, err := c.rest.Read(ctx, request("exchangeInfo", 0, q), readInfo)
	if err != nil {
		return nil, err
	}
	if err := c.set.SetLimits(limiter.REST, i.windows); err != nil {
		return nil, err
	}
	return i.symbols, nil
}

var (
	infoFields   = wire.Need("rateLimits", "symbols")
	symbolFields = wire.Need("symbol", "status", "baseAsset", "baseAssetPrecision", "quoteAsset", "quotePrecision", "quoteAssetPrecision",
		"baseCommissionPrecision", "quoteCommissionPrecision", "orderTypes", "filters")
)

func readInfo(r *wire.Reader) (i info) {
	for name := range r.Object(infoFields) {
		switch name {
		case "rateLimits":
			i.windows, _ = r.RateLimits()
		case "symbols":
			for range r.Array() {
				i.symbols = append(i.symbols, readSymbol(r))
			}
		}
	}
	return i
}

func readSymbol(r *wire.Reader) (s Symbol) {
	for name := range r.Object(symbolFields) {
		switch name {
		case "symbol":
			s.Symbol = string(r.Text())
		case "status":
			s.Status = string(r.Text())
		case "baseAsset":
			s.Base = string(r.Text())
		case "baseAssetPrecision":
			s.BasePrecision = int(r.Int())
		case "quoteAsset":
			s.Quote = string(r.Text())
		case "quotePrecision":
			s.QuotePrecision = int(r.Int())
		case "quoteAssetPrecision":
			s.QuoteAssetPrecision = int(r.Int())
		case "baseCommissionPrecision":
			s.BaseCommissionPrecision = int(r.Int())
		case "quoteCommissionPrecision":
			s.QuoteCommissionPrecision = int(r.Int())
		case "orderTypes":
			s.Orders = r.Texts()
		case "filters":
			s.PriceStep, s.SizeStep = r.Steps()
		}
	}
	return s
}

var bookFields = wire.Need("lastUpdateId", "bids", "asks")

// Book is the order book now, from 1 to 5000 levels of either side. Its weight
// is 5 up to 100 levels, 25 up to 500, 50 up to 1000 and 250 above. Diffs of
// package stream go on from it: the first to apply is the one that has the
// change after Last. Spot does not tell the time of it.
func (c *Client) Book(ctx context.Context, symbol string, levels int) (*market.Book, error) {
	q, err := rest.Named("symbol", symbol)
	if err != nil {
		return nil, err
	}
	if err := rest.Limit(q, levels, 5000); err != nil {
		return nil, err
	}
	return c.rest.Read(ctx, request("depth", levels, q), func(r *wire.Reader) *market.Book {
		b := &market.Book{Symbol: symbol}
		for name := range r.Object(bookFields) {
			switch name {
			case "lastUpdateId":
				b.Last = r.Int()
			case "bids":
				b.Bids = r.Levels(make([]market.Level, 0, levels))
			case "asks":
				b.Asks = r.Levels(make([]market.Level, 0, levels))
			}
		}
		return b
	})
}

var tradeFields = wire.Need("id", "price", "qty", "time", "isBuyerMaker")

// Trades is the last trades of the order book, up to 1000, the oldest first.
// Earlier ones are to be had from WS-API only.
func (c *Client) Trades(ctx context.Context, symbol string, limit int) ([]market.Trade, error) {
	q, err := rest.Named("symbol", symbol)
	if err != nil {
		return nil, err
	}
	if err := rest.Limit(q, limit, 1000); err != nil {
		return nil, err
	}
	return c.rest.List(ctx, request("trades", 0, q), func(r *wire.Reader) market.Trade {
		t := market.Trade{Symbol: symbol}
		for name := range r.Object(tradeFields) {
			switch name {
			case "id":
				t.ID = r.Int()
			case "price":
				t.Price = r.Decimal()
			case "qty":
				t.Size = r.Decimal()
			case "time":
				t.Time = r.Micro()
			case "isBuyerMaker": // the buyer was in the book before
				t.Taker = market.Buy
				if r.Bool() {
					t.Taker = market.Sell
				}
			}
		}
		return t
	})
}

var tickerFields = wire.Need("symbol", "openPrice", "highPrice", "lowPrice", "lastPrice", "volume", "quoteVolume", "closeTime")

// Tickers is what has happened in the last 24 hours, of all pairs that are
// traded. Event is the end of the 24 hours.
func (c *Client) Tickers(ctx context.Context) ([]market.Ticker, error) {
	q := new(rscl.Query).Set("type", "MINI").Set("symbolStatus", "TRADING")
	return c.rest.List(ctx, request("ticker/24hr", pool.All, q), func(r *wire.Reader) (t market.Ticker) {
		for name := range r.Object(tickerFields) {
			switch name {
			case "symbol":
				t.Symbol = string(r.Text())
			case "openPrice":
				t.Open = r.Decimal()
			case "highPrice":
				t.High = r.Decimal()
			case "lowPrice":
				t.Low = r.Decimal()
			case "lastPrice":
				t.Last = r.Decimal()
			case "volume":
				t.Volume = r.Decimal()
			case "quoteVolume":
				t.QuoteVolume = r.Decimal()
			case "closeTime":
				t.Event = r.Micro()
			}
		}
		return t
	})
}
