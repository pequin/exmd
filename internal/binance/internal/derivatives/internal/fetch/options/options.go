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

// Package options is the requests of options to REST. Each makes one, waits for
// the reply and returns it in the types of package market.
//
// Prices are for one contract, and sizes are numbers of contracts; Unit of a
// Symbol tells how many coins that is. Options have a limit of their own, and it
// is low: a weight of 400 a minute.
//
// The errors are those of Client.Read of package rest. wire.ErrArgument is one
// that the exchange would refuse: it has not been asked.
package options

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strconv"

	"github.com/pequin/dnum"
	"github.com/pequin/rscl"

	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/rest"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

const address = "https://eapi.binance.com"

// Config is what a Client is made of.
type Config struct {
	Set     *pool.Set     // of package limiter
	Log     *slog.Logger  // nil: slog.Default
	Options []rscl.Option // a proxy, TLS

	URL string // of a test
}

// Client makes the requests. It is safe for concurrent use. The first request
// to make is Symbols.
type Client struct {
	set  *pool.Set
	rest *rest.Client
}

// Open makes a client. It connects with the first request.
func Open(cfg Config) *Client {
	if cfg.URL == "" {
		cfg.URL = address
	}
	return &Client{cfg.Set, rest.New(rest.Config{Host: limiter.Options, URL: cfg.URL, Set: cfg.Set, Log: cfg.Log, Options: cfg.Options})}
}

// Close closes the connections. Requests on their way fail.
func (c *Client) Close() { c.rest.Close() }

func request(name string, size int, q *rscl.Query) rest.Request {
	return rest.Request{Name: name, Size: size, Path: "/eapi/v1/" + name, Query: q}
}

// Symbol is an option that is traded, or will be soon.
type Symbol struct {
	Symbol     string // "BTC-261225-50000-C"
	Underlying string // what it is about: "BTCUSDT"
	Quote      string
	Contract   string // "CRYPTO_OPTIONS", "TRADFI_OPTIONS"
	Type       string // of the underlying: "CRYPTO"
	Pending    bool   // it is not traded yet
	Call       bool   // the right to buy, else to sell
	Strike     dnum.Decimal
	Unit       dnum.Decimal // how many coins a contract is
	Expiry     stamp.Time   // the hour differs: 08:00 UTC, of metals 22:00, before a holiday 18:45

	PriceStep, SizeStep dnum.Decimal // prices and sizes are multiples of these
}

type info struct {
	windows []pool.Window
	symbols []Symbol
}

// Symbols is all options that are traded now, and those that are about to be. So
// there is time to ask for their streams before the first order. Their Book is
// empty and its Last is 0. That trading has begun, Contracts of package stream
// tells at once, and the exchange tells it here some 10 seconds later.
//
// It tells the limiter what the limits are, too, and that opens the pool: before
// the first Symbols the other requests return pool.ErrClosed.
func (c *Client) Symbols(ctx context.Context) ([]Symbol, error) {
	i, err := c.rest.Read(ctx, request("exchangeInfo", 0, nil), readInfo)
	if err != nil {
		return nil, err
	}
	if err := c.set.SetLimits(limiter.Options, i.windows); err != nil {
		return nil, err
	}
	return i.symbols, nil
}

var (
	infoFields   = wire.Need("optionSymbols").May("rateLimits")
	symbolFields = wire.Need("expiryDate", "filters", "symbol", "side", "strikePrice", "underlying", "unit", "quoteAsset", "status", "contractType", "underlyingType")
)

func readInfo(r *wire.Reader) (i info) {
	for name := range r.Object(infoFields) {
		switch name {
		case "rateLimits":
			i.windows, _ = r.RateLimits()
		case "optionSymbols":
			for range r.Array() {
				if s, listed := readSymbol(r); listed {
					i.symbols = append(i.symbols, s)
				}
			}
		}
	}
	return i
}

func readSymbol(r *wire.Reader) (s Symbol, listed bool) {
	for name := range r.Object(symbolFields) {
		switch name {
		case "symbol":
			s.Symbol = string(r.Text())
		case "underlying":
			s.Underlying = string(r.Text())
		case "quoteAsset":
			s.Quote = string(r.Text())
		case "contractType":
			s.Contract = string(r.Text())
		case "underlyingType":
			s.Type = string(r.Text())
		case "side":
			s.Call = r.OneOf("PUT", "CALL") == 1
		case "strikePrice":
			s.Strike = r.Decimal()
		case "unit":
			s.Unit = r.Decimal()
		case "expiryDate":
			s.Expiry = r.Milli()
		case "status":
			status := string(r.Text())
			s.Pending = status == "PENDING_TRADING"
			listed = s.Pending || status == "TRADING"
		case "filters":
			s.PriceStep, s.SizeStep = r.Steps()
		}
	}
	return s, listed
}

// depths is how many levels of an order book the exchange gives.
var depths = []int{10, 20, 50, 100, 1000}

var bookFields = wire.Need("bids", "asks", "T", "lastUpdateId")

// Book is the order book now, levels of either side: 10, 20, 50, 100 or 1000.
// Most are so small that 50 is all of it; if a side has as many as were asked
// for, there may be more. Diffs of package stream go on from it: the first to
// apply is the one after Last of the Book, by its Prev.
func (c *Client) Book(ctx context.Context, symbol string, levels int) (*market.Book, error) {
	if !slices.Contains(depths, levels) {
		return nil, fmt.Errorf("%w: %d levels, may be %v", wire.ErrArgument, levels, depths)
	}
	q, err := rest.Named("symbol", symbol)
	if err != nil {
		return nil, err
	}
	q.Set("limit", strconv.Itoa(levels))
	return c.rest.Read(ctx, request("depth", levels, q), func(r *wire.Reader) *market.Book {
		b := &market.Book{Symbol: symbol}
		for name := range r.Object(bookFields) {
			switch name {
			case "bids":
				b.Bids = r.Levels(nil)
			case "asks":
				b.Asks = r.Levels(nil)
			case "T":
				b.Time = r.Milli()
			case "lastUpdateId":
				b.Last = r.Int()
			}
		}
		return b
	})
}

var tradeFields = wire.Need("tradeId", "price", "qty", "side", "time")

// readTrade reads a trade. sign is 1 if side tells who took liquidity, and -1 if
// it tells the other one.
func readTrade(r *wire.Reader, t *market.Trade, fields *wire.Fields, sign market.Side) {
	for name := range r.Object(fields) {
		switch name {
		case "symbol":
			t.Symbol = string(r.Text())
		case "tradeId":
			t.ID = r.Int()
		case "price":
			t.Price = r.Decimal()
		case "qty":
			t.Size = r.Decimal()
		case "side":
			t.Taker = sign * market.Side(r.Int())
		case "time":
			t.Time = r.Milli()
		}
	}
}

// Trades is the last trades of an option, up to 100, the oldest first. Block
// trades are among them, without a mark: see BlockTrades.
func (c *Client) Trades(ctx context.Context, symbol string, limit int) ([]market.Trade, error) {
	q, err := rest.Named("symbol", symbol)
	if err != nil {
		return nil, err
	}
	if err := rest.Limit(q, limit, 100); err != nil { // it takes more, and returns 100
		return nil, err
	}
	return c.rest.List(ctx, request("trades", 0, q), func(r *wire.Reader) market.Trade {
		t := market.Trade{Symbol: symbol}
		readTrade(r, &t, tradeFields, 1)
		return t
	})
}

var blockFields = wire.Need("symbol", "tradeId", "price", "qty", "side", "time")

// BlockTrades is the last block trades of all options, up to 500, the newest
// first: some months. Those of one deal have the same time. They have the numbers
// that they have in Trades, so they tell which trades there are of this kind.
func (c *Client) BlockTrades(ctx context.Context, limit int) ([]market.Trade, error) {
	q := new(rscl.Query)
	if err := rest.Limit(q, limit, 500); err != nil {
		return nil, err
	}
	return c.rest.List(ctx, request("blockTrades", 0, q), func(r *wire.Reader) market.Trade {
		t := market.Trade{Kind: market.Block}
		readTrade(r, &t, blockFields, -1) // the opposite of what Trades has, checked on 17
		return t
	})
}

var tickerFields = wire.Need("symbol", "lastPrice", "open", "high", "low", "volume", "amount").May("closeTime")

// Tickers is what has happened to all options in 24 hours, those that are not
// traded yet too. Those are not the
// last ones if an option has not traded since, but the hours before its last
// trade, whose time Event is. If it has never traded, all is 0.
//
// It takes a tenth of what the exchange allows in a minute.
func (c *Client) Tickers(ctx context.Context) ([]market.Ticker, error) {
	return c.rest.List(ctx, request("ticker", pool.All, nil), func(r *wire.Reader) (t market.Ticker) {
		for name := range r.Object(tickerFields) {
			switch name {
			case "symbol":
				t.Symbol = string(r.Text())
			case "lastPrice":
				t.Last = r.Decimal()
			case "open":
				t.Open = r.Decimal()
			case "high":
				t.High = r.Decimal()
			case "low":
				t.Low = r.Decimal()
			case "volume":
				t.Volume = r.Decimal()
			case "amount":
				t.QuoteVolume = r.Decimal()
			case "closeTime":
				t.Event = r.Milli()
			}
		}
		return t
	})
}

var exerciseFields = wire.Need("symbol", "strikePrice", "realStrikePrice", "expiryDate", "strikeResult")

// Exercises is how the last options to expire have ended, up to 2000, the newest
// first: more than a week. They are there within a minute after the expiry.
func (c *Client) Exercises(ctx context.Context, limit int) ([]market.Exercise, error) {
	q := new(rscl.Query)
	if err := rest.Limit(q, limit, 2000); err != nil {
		return nil, err
	}
	return c.rest.List(ctx, request("exerciseHistory", 0, q), func(r *wire.Reader) (x market.Exercise) {
		for name := range r.Object(exerciseFields) {
			switch name {
			case "symbol":
				x.Symbol = string(r.Text())
			case "strikePrice":
				x.Strike = r.Decimal()
			case "realStrikePrice":
				x.Settle = r.Decimal()
			case "expiryDate":
				x.Time = r.Milli()
			case "strikeResult":
				x.Exercised = r.OneOf("EXTRINSIC_VALUE_EXPIRED", "REALISTIC_VALUE_STRICKEN") == 1
			}
		}
		return x
	})
}
