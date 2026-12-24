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

// Package futures is what the streams of USDⓈ-M and COIN-M futures have in
// common: how their events are read. Which streams a market has and where they
// come from, tell packages linear and inverse. Package options uses what it can.
package futures

import (
	"log/slog"

	"github.com/pequin/exmd/internal/binance/internal/feed"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/market"
)

// One is the order of events that are numbered one by one, or by a number that
// only grows.
func One(n int64) feed.Order { return feed.Order{First: n, Last: n} }

// Milli is a millisecond in nanoseconds: times are read as the one and kept as
// the other.
const Milli = 1_000_000

// Taker tells who took liquidity from whether the buyer was in the book before.
func Taker(buyerMaker bool) market.Side {
	if buyerMaker {
		return market.Sell
	}
	return market.Buy
}

// Trades is @trade. An unknown kind of a trade goes to the log. A hole would show
// only with the next trade, and that may take hours: hence Silent.
func Trades(log *slog.Logger) feed.Kind[market.Trade] {
	return feed.Kind[market.Trade]{
		Suffix: "@trade", Key: feed.Number("t", 1), PerSocket: 100, Silent: true,
		Read:  func(r *wire.Reader, symbol string, t *market.Trade) { readTrade(r, symbol, t, log) },
		Order: func(t *market.Trade) feed.Order { return One(t.ID) },
	}
}

var tradeFields = wire.Need("E", "T", "t", "p", "q", "X", "m")

func readTrade(r *wire.Reader, symbol string, t *market.Trade, log *slog.Logger) {
	*t = market.Trade{Symbol: symbol}
	for name := range r.Object(tradeFields) {
		switch name {
		case "E":
			t.Event = r.Milli()
		case "T":
			t.Time = r.Milli()
		case "t":
			t.ID = r.Int()
		case "p":
			t.Price = r.Decimal()
		case "q":
			t.Size = r.Decimal()
		case "X":
			switch x := r.Text(); string(x) {
			case "MARKET":
			case "RPI":
				t.Kind = market.Retail
			case "INSURANCE_FUND":
				t.Kind = market.Insurance
			case "ADL":
				t.Kind = market.ADL
			case "NA":
				t.Kind = market.None
			default:
				t.Kind = market.Other
				log.Warn(journal.Unfamiliar, journal.Stream, "@trade", journal.Code, string(x), "symbol", symbol, "id", t.ID)
			}
		case "m":
			t.Taker = Taker(r.Bool())
		}
	}
	if t.Kind == market.None && t.Size.Sign() != 0 { // it has never been so
		t.Kind = market.Other
	}
}

// AggTrades is @aggTrade. retail: the market has orders for retail users, and
// then the events have nq.
func AggTrades(retail bool) feed.Kind[market.AggTrade] {
	fields := wire.Need("E", "a", "p", "q", "f", "l", "T", "m")
	if retail {
		fields = wire.Need("E", "a", "p", "q", "nq", "f", "l", "T", "m")
	}
	return feed.Kind[market.AggTrade]{
		Suffix: "@aggTrade", Key: feed.Number("a", 1), PerSocket: 100, Silent: true,
		Read:  func(r *wire.Reader, symbol string, t *market.AggTrade) { readAggTrade(r, symbol, t, fields, retail) },
		Order: func(t *market.AggTrade) feed.Order { return One(t.ID) },
	}
}

func readAggTrade(r *wire.Reader, symbol string, t *market.AggTrade, fields *wire.Fields, retail bool) {
	*t = market.AggTrade{Symbol: symbol}
	for name := range r.Object(fields) {
		switch name {
		case "E":
			t.Event = r.Milli()
		case "a":
			t.ID = r.Int()
		case "p":
			t.Price = r.Decimal()
		case "q":
			t.Size = r.Decimal()
		case "nq":
			t.Shown = r.Decimal()
		case "f":
			t.First = r.Int()
		case "l":
			t.Last = r.Int()
		case "T":
			t.Time = r.Milli()
		case "m":
			t.Taker = Taker(r.Bool())
		}
	}
	if !retail {
		t.Shown = t.Size
	}
}

// Diffs is @depth or @rpiDepth: the numbers have holes, and pu, the last number
// of the event before, tells whether something is missing.
//
// There may be no change for hours. So whenever nobody has listened for a while,
// and at the beginning, there is a Gap with Next 0. A Book asked for after that
// goes together with the changes; one asked for before may not.
func Diffs(suffix string) feed.Kind[market.Diff] {
	return feed.Kind[market.Diff]{
		Suffix: suffix, Read: readDiff, Key: feed.Number("u", 1), PerSocket: 100, Silent: true,
		Order: func(d *market.Diff) feed.Order { return feed.Order{First: d.First, Last: d.Last, Prev: d.Prev} },
	}
}

var diffFields = wire.Need("E", "T", "U", "u", "pu", "b", "a")

func readDiff(r *wire.Reader, symbol string, d *market.Diff) {
	*d = market.Diff{Symbol: symbol, Bids: d.Bids[:0], Asks: d.Asks[:0]}
	for name := range r.Object(diffFields) {
		switch name {
		case "E":
			d.Event = r.Milli()
		case "T":
			d.Time = r.Milli()
		case "U":
			d.First = r.Int()
		case "u":
			d.Last = r.Int()
		case "pu":
			d.Prev = r.Int()
		case "b":
			d.Bids = r.Levels(d.Bids)
		case "a":
			d.Asks = r.Levels(d.Asks)
		}
	}
}

// Quotes is @bookTicker.
var Quotes = feed.Kind[market.Quote]{
	Suffix: "@bookTicker", Key: feed.Number("u", 1), PerSocket: 50, Newest: true,
	Read:  func(r *wire.Reader, symbol string, q *market.Quote) { readQuote(r, symbol, q, quoteFields) },
	Order: func(q *market.Quote) feed.Order { return One(q.ID) },
}

// AllQuotes is a stream with the quotes of all symbols. The numbers grow for
// every symbol by itself.
func AllQuotes(name string) feed.Kind[market.Quote] {
	return feed.Kind[market.Quote]{
		Suffix: name, PerSocket: 1, Newest: true,
		Read: func(r *wire.Reader, _ string, q *market.Quote) { readQuote(r, "", q, allQuotesFields) },
		Order: func(q *market.Quote) feed.Order {
			o := One(q.ID)
			o.Lane = q.Symbol
			return o
		},
	}
}

var (
	quoteFields     = wire.Need("u", "b", "B", "a", "A", "T", "E")
	allQuotesFields = wire.Need("u", "s", "b", "B", "a", "A", "T", "E")
)

func readQuote(r *wire.Reader, symbol string, q *market.Quote, fields *wire.Fields) {
	*q = market.Quote{Symbol: symbol}
	for name := range r.Object(fields) {
		switch name {
		case "s":
			q.Symbol = string(r.Text())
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
		case "T":
			q.Time = r.Milli()
		case "E":
			q.Event = r.Milli()
		}
	}
}

// Liquidations is @forceOrder. They have no number, but those of one contract
// come a second apart.
var Liquidations = feed.Kind[market.Liquidation]{
	Suffix: "@forceOrder", Read: readLiquidation, Key: feed.Number("E", Milli), PerSocket: 1000, Newest: true, Silent: true,
	Order: func(l *market.Liquidation) feed.Order { return One(int64(l.Event)) },
}

var (
	liquidationFields = wire.Need("E", "o")
	orderFields       = wire.Need("S", "p", "ap", "z", "T")
)

func readLiquidation(r *wire.Reader, symbol string, l *market.Liquidation) {
	*l = market.Liquidation{Symbol: symbol}
	for name := range r.Object(liquidationFields) {
		switch name {
		case "E":
			l.Event = r.Milli()
		case "o":
			for name := range r.Object(orderFields) {
				switch name {
				case "S":
					switch string(r.Text()) {
					case "BUY":
						l.Side = market.Buy
					case "SELL":
						l.Side = market.Sell
					}
				case "p":
					l.Price = r.Decimal()
				case "ap":
					l.Average = r.Decimal()
				case "z":
					l.Size = r.Decimal()
				case "T":
					l.Time = r.Milli()
				}
			}
		}
	}
}

var markFields = wire.Need("E", "s", "p", "P", "i", "r", "T", "st")

// ReadMark reads a mark, by itself or in a list. st tells whose contract it is:
// 1 for USDⓈ-M, 2 for COIN-M.
func ReadMark(r *wire.Reader, x *market.Mark) (st int64) {
	*x = market.Mark{}
	for name := range r.Object(markFields) {
		switch name {
		case "E":
			x.Event = r.Milli()
		case "s":
			x.Symbol = string(r.Text())
		case "p":
			x.Price = r.Decimal()
		case "P":
			x.Settle = r.Decimal()
		case "i":
			x.Index = r.Decimal()
		case "r":
			x.Funding = r.Decimal()
		case "T":
			x.NextFunding = r.Milli()
		case "st":
			st = r.Int()
		}
	}
	return st
}

var tickerFields = wire.Need("E", "s", "c", "o", "h", "l", "v", "q", "st")

// ReadTicker is the same for a ticker.
func ReadTicker(r *wire.Reader, x *market.Ticker) (st int64) {
	*x = market.Ticker{}
	for name := range r.Object(tickerFields) {
		switch name {
		case "E":
			x.Event = r.Milli()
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
		case "st":
			st = r.Int()
		}
	}
	return st
}

var indexFields = wire.Need("E", "s", "p")

// ReadIndex reads the price of an index.
func ReadIndex(r *wire.Reader, x *market.Index) {
	*x = market.Index{}
	for name := range r.Object(indexFields) {
		switch name {
		case "E":
			x.Event = r.Milli()
		case "s":
			x.Symbol = string(r.Text())
		case "p":
			x.Price = r.Decimal()
		}
	}
}

// Contracts is !contractInfo, or another stream like it: several may change at
// the same time.
func Contracts(name string) feed.Kind[market.Contract] {
	return feed.Kind[market.Contract]{
		Suffix: name, Read: readContract, PerSocket: 1, Newest: true, Silent: true,
		Order: func(c *market.Contract) feed.Order {
			o := One(int64(c.Event))
			o.Lane = c.Symbol
			return o
		},
	}
}

var contractFields = wire.Need("E", "s")

func readContract(r *wire.Reader, _ string, c *market.Contract) {
	*c = market.Contract{}
	for name := range r.Object(contractFields) {
		switch name {
		case "E":
			c.Event = r.Milli()
		case "s":
			c.Symbol = string(r.Text())
		}
	}
}
