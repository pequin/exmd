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

// Package stream is the streams of Spot: which there are and how to read them.
// Everything else, the connections, the two copies, the moves, is in package
// feed.
//
// Every function opens the streams of one type. Which symbols to bring is up
// to Add and Remove of the Feed; a symbol costs only the types it is added to.
package stream

import (
	"log/slog"

	"github.com/pequin/wscl"

	"github.com/pequin/exmd/internal/binance/internal/feed"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/session"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/conductor"
	"github.com/pequin/exmd/internal/market"
)

// The times of Spot come in microseconds if asked for.
const (
	address = "wss://data-stream.binance.vision/stream?timeUnit=MICROSECOND"
	second  = "wss://stream.binance.com/stream?timeUnit=MICROSECOND" // of the second copies
)

// Config is what all streams of Spot share.
type Config struct {
	Set     *pool.Set         // of package limiter
	Member  *conductor.Member // Spot
	Log     *slog.Logger      // nil: slog.Default
	Options []wscl.Option     // a proxy, TLS

	URL, Second string // of a test
}

func open[E any](cfg Config, kind feed.Kind[E], emit func(e *E), gap func(g market.Gap)) *feed.Feed[E] {
	if cfg.URL == "" {
		cfg.URL, cfg.Second = address, second
	}
	return feed.Open(feed.Config{
		Host: limiter.Stream, URL: cfg.URL, Second: session.Address{Host: limiter.SecondStream, URL: cfg.Second}, Set: cfg.Set, Member: cfg.Member, Log: cfg.Log, Options: cfg.Options,
	}, kind, emit, gap)
}

func noGap(market.Gap) {}

// one is the order of events that are numbered one by one, or by a number that
// only grows.
func one(n int64) feed.Order { return feed.Order{First: n, Last: n} }

var trades = feed.Kind[market.Trade]{
	Suffix: "@trade", Read: readTrade, Key: feed.Number("t", 1), PerSocket: 100, Silent: true,
	Order: func(t *market.Trade) feed.Order { return one(t.ID) },
}

// Trades is every trade of the order book. A Gap can be filled by History of
// package query.
//
// Many pairs have no trade for hours, and a hole shows only with the next one.
// So whenever nobody has listened for a while, and at the beginning, there is a
// Gap with Next 0: there may be trades after After.
func Trades(cfg Config, emit func(t *market.Trade), gap func(g market.Gap)) *feed.Feed[market.Trade] {
	return open(cfg, trades, emit, gap)
}

var blockTrades = feed.Kind[market.Trade]{
	Suffix: "@blockTrade", Read: readBlockTrade, Key: feed.Number("t", 1), PerSocket: 1000, Silent: true,
	Order: func(t *market.Trade) feed.Order { return one(t.ID) },
}

// BlockTrades is the large deals made past the order book, of kind Block. There are a
// few a year. Their numbers are not those of Trades and start at 0 for every
// symbol.
//
// Whenever nobody has listened for a while, and at the beginning, there is a Gap
// with Next 0: ask WS-API for all trades from After+1 on.
func BlockTrades(cfg Config, emit func(t *market.Trade), gap func(g market.Gap)) *feed.Feed[market.Trade] {
	return open(cfg, blockTrades, emit, gap)
}

var tradeFields = wire.Need("E", "t", "p", "q", "T", "m")

func readTrade(r *wire.Reader, symbol string, t *market.Trade) {
	*t = market.Trade{Symbol: symbol}
	for name := range r.Object(tradeFields) {
		switch name {
		case "E":
			t.Event = r.Micro()
		case "t":
			t.ID = r.Int()
		case "p":
			t.Price = r.Decimal()
		case "q":
			t.Size = r.Decimal()
		case "T":
			t.Time = r.Micro()
		case "m": // the buyer was in the book before
			t.Taker = market.Buy
			if r.Bool() {
				t.Taker = market.Sell
			}
		}
	}
}

func readBlockTrade(r *wire.Reader, symbol string, t *market.Trade) {
	readTrade(r, symbol, t)
	t.Kind = market.Block
}

var diffs = feed.Kind[market.Diff]{
	Suffix: "@depth@100ms", Read: readDiff, Key: feed.Number("u", 1), PerSocket: 100, Silent: true,
	Order: func(d *market.Diff) feed.Order { return feed.Order{First: d.First, Last: d.Last} },
}

// Diffs is the changes of the order book, ten times a second. They go on from a
// Book of REST; after a Gap a new one is needed. Whenever nobody has listened for
// a while, and at the beginning, there is a Gap with Next 0: ask for the Book
// after it.
func Diffs(cfg Config, emit func(d *market.Diff), gap func(g market.Gap)) *feed.Feed[market.Diff] {
	return open(cfg, diffs, emit, gap)
}

var diffFields = wire.Need("E", "U", "u", "b", "a")

func readDiff(r *wire.Reader, symbol string, d *market.Diff) {
	*d = market.Diff{Symbol: symbol, Bids: d.Bids[:0], Asks: d.Asks[:0]}
	for name := range r.Object(diffFields) {
		switch name {
		case "E":
			d.Event = r.Micro()
		case "U":
			d.First = r.Int()
		case "u":
			d.Last = r.Int()
		case "b":
			d.Bids = r.Levels(d.Bids)
		case "a":
			d.Asks = r.Levels(d.Asks)
		}
	}
}

var top = feed.Kind[market.Book]{
	Suffix: "@depth20@100ms", Read: readTop, Key: feed.Number("lastUpdateId", 1), PerSocket: 100, Newest: true,
	Order: func(b *market.Book) feed.Order { return one(b.Last) },
}

// Top is the best 20 prices of either side of the order book, ten times a
// second, if they have changed. Every Book is complete, so nothing has to be
// done if one is missing. Spot does not tell the time of them.
func Top(cfg Config, emit func(b *market.Book)) *feed.Feed[market.Book] {
	return open(cfg, top, emit, noGap)
}

var topFields = wire.Need("lastUpdateId", "bids", "asks")

func readTop(r *wire.Reader, symbol string, b *market.Book) {
	*b = market.Book{Symbol: symbol, Bids: b.Bids[:0], Asks: b.Asks[:0]}
	for name := range r.Object(topFields) {
		switch name {
		case "lastUpdateId":
			b.Last = r.Int()
		case "bids":
			b.Bids = r.Levels(b.Bids)
		case "asks":
			b.Asks = r.Levels(b.Asks)
		}
	}
}

var quotes = feed.Kind[market.Quote]{
	Suffix: "@bookTicker", Read: readQuote, Key: feed.Number("u", 1), PerSocket: 50, Newest: true,
	Order: func(q *market.Quote) feed.Order { return one(q.ID) },
}

// Quotes is the best price of either side with every change of it. Spot does
// not tell the time of them.
func Quotes(cfg Config, emit func(q *market.Quote)) *feed.Feed[market.Quote] {
	return open(cfg, quotes, emit, noGap)
}

var quoteFields = wire.Need("u", "b", "B", "a", "A")

func readQuote(r *wire.Reader, symbol string, q *market.Quote) {
	*q = market.Quote{Symbol: symbol}
	for name := range r.Object(quoteFields) {
		switch name {
		case "u":
			q.ID = r.Int()
		case "b":
			q.Bid.Price = r.Decimal()
		case "B":
			q.Bid.Size = r.Decimal()
		case "a":
			q.Ask.Price = r.Decimal()
		case "A":
			q.Ask.Size = r.Decimal()
		}
	}
}

// The list comes once a second, and has no number. Its time does: that of the
// first ticker, the same in both copies or almost so.
var tickers = feed.Kind[market.Tickers]{
	Suffix: "!miniTicker@arr", Read: readTickers, Key: feed.Number("E", 1000), PerSocket: 1, Newest: true, Apart: 500_000_000,
	Order: func(t *market.Tickers) feed.Order {
		if len(t.List) == 0 {
			return feed.Order{}
		}
		return one(int64(t.List[0].Event))
	},
}

// Tickers is the prices of the whole market and what has happened to them in
// 24 hours, once a second, of the symbols where something has changed. It is one
// stream, which comes without Add.
func Tickers(cfg Config, emit func(t *market.Tickers)) *feed.Feed[market.Tickers] {
	f := open(cfg, tickers, emit, noGap)
	f.Add(feed.Stream{})
	return f
}

var tickerFields = wire.Need("E", "s", "c", "o", "h", "l", "v", "q")

func readTickers(r *wire.Reader, _ string, t *market.Tickers) {
	*t = market.Tickers{List: t.List[:0]}
	for range r.Array() {
		var x market.Ticker
		for name := range r.Object(tickerFields) {
			switch name {
			case "E":
				x.Event = r.Micro()
			case "s":
				x.Symbol = string(r.Text())
			case "c":
				x.Last = r.Decimal()
			case "o":
				x.Open = r.Decimal()
			case "h":
				x.High = r.Decimal()
			case "l":
				x.Low = r.Decimal()
			case "v":
				x.Volume = r.Decimal()
			case "q":
				x.QuoteVolume = r.Decimal()
			}
		}
		t.List = append(t.List, x)
		t.Event = max(t.Event, x.Event)
	}
}
