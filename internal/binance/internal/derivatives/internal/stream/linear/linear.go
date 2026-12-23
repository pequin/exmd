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

// Package linear is the streams of USDⓈ-M futures: which there are and how to
// read them. Everything else, the connections, the two copies, the moves, is in
// package feed.
//
// What can be computed exactly from other streams, such as candles, is not
// here. The streams of one contract come for those given to Add of the Feed;
// those of the whole market come by themselves.
//
// The exchange has two addresses, and a stream asked for at the wrong one is
// silent without an error. Two of the streams, @trade and @depth@0ms, are not in
// its documentation. In case they go away there are AggTrades and SlowDiffs,
// which bring the same with less detail.
package linear

import (
	"log/slog"

	"github.com/pequin/wscl"

	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/feed"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/conductor"
	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/market"
)

const (
	address = "wss://fstream.binance.com"

	// The two addresses there.
	public = "/public/stream"
	common = "/market/stream"
)

// Config is what all streams of linear share.
type Config struct {
	Set     *pool.Set         // of package limiter
	Member  *conductor.Member // linear
	Log     *slog.Logger      // nil: slog.Default
	Options []wscl.Option     // a proxy, TLS

	url string // of a test
}

func open[E any](cfg Config, path string, kind feed.Kind[E], emit func(e *E), gap func(g market.Gap)) *feed.Feed[E] {
	if cfg.url == "" {
		cfg.url = address
	}
	return feed.Open(feed.Config{
		Host: limiter.LinearStream, URL: cfg.url + path, Set: cfg.Set, Member: cfg.Member, Log: cfg.Log, Options: cfg.Options,
	}, kind, emit, gap)
}

// whole opens a stream of the whole market, which has no symbol.
func whole[E any](cfg Config, kind feed.Kind[E], emit func(e *E), gap func(g market.Gap)) *feed.Feed[E] {
	f := open(cfg, common, kind, emit, gap)
	f.Add(feed.Stream{})
	return f
}

func noGap(market.Gap) {}

// one is the order of events that are numbered one by one, or by a number that
// only grows.
func one(n int64) feed.Order { return feed.Order{First: n, Last: n} }

// milli is a millisecond in nanoseconds: times are read as the one and kept as
// the other.
const milli = 1_000_000

// taker tells who took liquidity from whether the buyer was in the book before.
func taker(buyerMaker bool) market.Side {
	if buyerMaker {
		return market.Sell
	}
	return market.Buy
}

func trades(log *slog.Logger) feed.Kind[market.Trade] {
	return feed.Kind[market.Trade]{
		Suffix: "@trade", Key: feed.Number("t", 1), PerSocket: 100,
		Read:  func(r *wire.Reader, symbol string, t *market.Trade) { readTrade(r, symbol, t, log) },
		Order: func(t *market.Trade) feed.Order { return one(t.ID) },
	}
}

// Trades is every trade, those of the insurance fund and forced ones too. The
// trades of a liquidation are Regular; see Liquidations.
//
// Now and then the exchange uses up a number without a trade. It comes as one of
// kind None, so that the numbers go on without a hole.
//
// A Gap can be filled by REST, as far as the last 1000 trades go, and for two
// days back with AggTrades. REST and the archive of the exchange leave out the
// numbers of kinds None, Insurance and ADL, so one that they do not have is not
// lost, but which kind it was cannot be told any more.
func Trades(cfg Config, emit func(t *market.Trade), gap func(g market.Gap)) *feed.Feed[market.Trade] {
	return open(cfg, public, trades(journal.New(cfg.Log).With(journal.Host, limiter.LinearStream)), emit, gap)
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
			t.Taker = taker(r.Bool())
		}
	}
	if t.Kind == market.None && t.Size.Sign() != 0 { // it has never been so
		t.Kind = market.Other
	}
}

var aggTrades = feed.Kind[market.AggTrade]{
	Suffix: "@aggTrade", Read: readAggTrade, Key: feed.Number("a", 1), PerSocket: 100,
	Order: func(t *market.AggTrade) feed.Order { return one(t.ID) },
}

// AggTrades is the trades of the order book, those of one order at one price
// put together, up to 150 ms after they were made. It is there in case Trades
// goes away. A Gap can be filled by REST for two days back.
func AggTrades(cfg Config, emit func(t *market.AggTrade), gap func(g market.Gap)) *feed.Feed[market.AggTrade] {
	return open(cfg, common, aggTrades, emit, gap)
}

var aggTradeFields = wire.Need("E", "a", "p", "q", "nq", "f", "l", "T", "m")

func readAggTrade(r *wire.Reader, symbol string, t *market.AggTrade) {
	*t = market.AggTrade{Symbol: symbol}
	for name := range r.Object(aggTradeFields) {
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
			t.Taker = taker(r.Bool())
		}
	}
}

// diffs: the numbers have holes, and pu, the last number of the event before,
// tells whether something is missing.
func diffs(suffix string) feed.Kind[market.Diff] {
	return feed.Kind[market.Diff]{
		Suffix: suffix, Read: readDiff, Key: feed.Number("u", 1), PerSocket: 100,
		Order: func(d *market.Diff) feed.Order { return feed.Order{First: d.First, Last: d.Last, Prev: d.Prev} },
	}
}

// Diffs is the changes of the order book as they come, every 30 ms or so. They
// go on from a Book of REST; after a Gap a new one is needed. What has been
// missed cannot be asked for again. Orders for retail users are not in it.
func Diffs(cfg Config, emit func(d *market.Diff), gap func(g market.Gap)) *feed.Feed[market.Diff] {
	return open(cfg, public, diffs("@depth@0ms"), emit, gap)
}

// SlowDiffs is the same ten times a second. It is there in case Diffs goes
// away.
func SlowDiffs(cfg Config, emit func(d *market.Diff), gap func(g market.Gap)) *feed.Feed[market.Diff] {
	return open(cfg, public, diffs("@depth@100ms"), emit, gap)
}

// RetailDiffs is the changes, twice a second, of the order book together with
// the orders that only retail users see and meet. Their part is what this book
// has more than the other. It goes on from a Book of its own request of REST.
func RetailDiffs(cfg Config, emit func(d *market.Diff), gap func(g market.Gap)) *feed.Feed[market.Diff] {
	return open(cfg, public, diffs("@rpiDepth@500ms"), emit, gap)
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

var quotes = feed.Kind[market.Quote]{
	Suffix: "@bookTicker", Read: readQuote, Key: feed.Number("u", 1), PerSocket: 50, Newest: true,
	Order: func(q *market.Quote) feed.Order { return one(q.ID) },
}

// Quotes is the best price of either side with every change of it.
func Quotes(cfg Config, emit func(q *market.Quote)) *feed.Feed[market.Quote] {
	return open(cfg, public, quotes, emit, noGap)
}

var quoteFields = wire.Need("u", "b", "B", "a", "A", "T", "E")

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
		case "T":
			q.Time = r.Milli()
		case "E":
			q.Event = r.Milli()
		}
	}
}

// liquidations have no number, but those of one contract come a second apart.
var liquidations = feed.Kind[market.Liquidation]{
	Suffix: "@forceOrder", Read: readLiquidation, Key: feed.Number("E", milli), PerSocket: 1000, Newest: true, Silent: true,
	Order: func(l *market.Liquidation) feed.Order { return one(int64(l.Event)) },
}

// Liquidations is the largest liquidation of a contract in every second that has
// one, about a second later. The others the exchange does not tell; their trades
// are in Trades, without a mark.
//
// Whenever nobody has listened for a while, and at the beginning, there is a Gap
// with Next 0. After is a time there, that of the last one, or -1 if there was
// none. What was missed cannot be asked for again.
//
// There is one stream for all contracts too, but it has nothing to join two
// copies of it by.
func Liquidations(cfg Config, emit func(l *market.Liquidation), gap func(g market.Gap)) *feed.Feed[market.Liquidation] {
	return open(cfg, common, liquidations, emit, gap)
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

var indexes = feed.Kind[market.Index]{
	Suffix: "@compositeIndex", Read: readIndex, Key: feed.Number("E", milli), PerSocket: 100, Newest: true,
	Order: func(x *market.Index) feed.Order { return one(int64(x.Event)) },
}

// Indexes is what the contracts about an index are made of, once a second. Only
// contracts whose underlying type is INDEX have it; the others are silent.
func Indexes(cfg Config, emit func(x *market.Index)) *feed.Feed[market.Index] {
	return open(cfg, common, indexes, emit, noGap)
}

var (
	indexFields = wire.Need("E", "p", "c")
	partFields  = wire.Need("b", "q", "w", "W", "i")
)

func readIndex(r *wire.Reader, symbol string, x *market.Index) {
	*x = market.Index{Symbol: symbol, Parts: x.Parts[:0]}
	for name := range r.Object(indexFields) {
		switch name {
		case "E":
			x.Event = r.Milli()
		case "p":
			x.Price = r.Decimal()
		case "c":
			for range r.Array() {
				var p market.Part
				for name := range r.Object(partFields) {
					switch name {
					case "b":
						p.Base = string(r.Text())
					case "q":
						p.Quote = string(r.Text())
					case "w":
						p.Quantity = r.Decimal()
					case "W":
						p.Weight = r.Decimal()
					case "i":
						p.Price = r.Decimal()
					}
				}
				x.Parts = append(x.Parts, p)
			}
		}
	}
}

// ours is st of the contracts of this market. The streams of the whole market
// have those of COIN-M too, with 2.
const ours = 1

// marks: every second there are two lists, one of contracts about shares, metals
// and currencies and one of all others, each with a time of its own. Which one it
// is shows by its first contract.
var marks = feed.Kind[market.Marks]{
	Suffix: "!markPrice@arr@1s", Read: readMarks, PerSocket: 1, Newest: true,
	Order: func(m *market.Marks) feed.Order {
		o := one(int64(m.Event))
		if len(m.List) == 0 {
			o.Void = true
		} else {
			o.Lane = m.List[0].Symbol
		}
		return o
	},
}

// Marks is the mark price, the index and the funding of all contracts, once a
// second, in two lists. There are contracts in it that are not traded any more.
func Marks(cfg Config, emit func(m *market.Marks)) *feed.Feed[market.Marks] {
	return whole(cfg, marks, emit, noGap)
}

var markFields = wire.Need("E", "s", "p", "P", "i", "r", "T", "st")

func readMarks(r *wire.Reader, _ string, m *market.Marks) {
	*m = market.Marks{List: m.List[:0]}
	for range r.Array() {
		var x market.Mark
		var st int64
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
		m.Event = max(m.Event, x.Event)
		if st == ours {
			m.List = append(m.List, x)
		}
	}
}

// The list comes once a second. The times in it differ, and the newest is that
// of the list.
var tickers = feed.Kind[market.Tickers]{
	Suffix: "!miniTicker@arr", Read: readTickers, PerSocket: 1, Newest: true, Apart: 500 * milli,
	Order: func(t *market.Tickers) feed.Order {
		o := one(int64(t.Event))
		o.Void = len(t.List) == 0
		return o
	},
}

// Tickers is the prices of the whole market and what has happened to them in
// 24 hours, once a second, of the contracts where something has changed.
func Tickers(cfg Config, emit func(t *market.Tickers)) *feed.Feed[market.Tickers] {
	return whole(cfg, tickers, emit, noGap)
}

var tickerFields = wire.Need("E", "s", "c", "o", "h", "l", "v", "q", "st")

func readTickers(r *wire.Reader, _ string, t *market.Tickers) {
	*t = market.Tickers{List: t.List[:0]}
	for range r.Array() {
		var x market.Ticker
		var st int64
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
		t.Event = max(t.Event, x.Event)
		if st == ours {
			t.List = append(t.List, x)
		}
	}
}

var assets = feed.Kind[market.Assets]{
	Suffix: "!assetIndex@arr", Read: readAssets, Key: feed.Number("E", milli), PerSocket: 1, Newest: true,
	Order: func(a *market.Assets) feed.Order { return one(int64(a.Event)) },
}

// Assets is what the assets that serve as collateral are worth in dollars, once
// a second: USDT and USDC too.
func Assets(cfg Config, emit func(a *market.Assets)) *feed.Feed[market.Assets] {
	return whole(cfg, assets, emit, noGap)
}

var assetFields = wire.Need("E", "s", "i", "B", "A", "Q", "G")

func readAssets(r *wire.Reader, _ string, a *market.Assets) {
	*a = market.Assets{List: a.List[:0]}
	for range r.Array() {
		var x market.Asset
		for name := range r.Object(assetFields) {
			switch name {
			case "E":
				if e := r.Milli(); a.Event == 0 { // as the Key sees it
					a.Event = e
				}
			case "s":
				x.Symbol = string(r.Text())
			case "i":
				x.Index = r.Decimal()
			case "B":
				x.Bid = r.Decimal()
			case "A":
				x.Ask = r.Decimal()
			case "Q":
				x.AutoBid = r.Decimal()
			case "G":
				x.AutoAsk = r.Decimal()
			}
		}
		a.List = append(a.List, x)
	}
}

// sessions: all of them come every second, at the same time and in no order.
var sessions = feed.Kind[market.Session]{
	Suffix: "tradingSession", Read: readSession, PerSocket: 1, Newest: true,
	Order: func(s *market.Session) feed.Order {
		o := one(int64(s.Event))
		o.Lane = s.Market
		return o
	},
}

// Sessions is whether the exchanges of shares, metals and currencies are open,
// each of them once a second.
func Sessions(cfg Config, emit func(s *market.Session)) *feed.Feed[market.Session] {
	return whole(cfg, sessions, emit, noGap)
}

var sessionFields = wire.Need("e", "E", "t", "T", "S")

func readSession(r *wire.Reader, _ string, s *market.Session) {
	*s = market.Session{}
	for name := range r.Object(sessionFields) {
		switch name {
		case "e":
			s.Market = string(r.Text())
		case "E":
			s.Event = r.Milli()
		case "t":
			s.Begin = r.Milli()
		case "T":
			s.End = r.Milli()
		case "S":
			s.State = string(r.Text())
		}
	}
}

// contracts: several may change at the same time.
var contracts = feed.Kind[market.Contract]{
	Suffix: "!contractInfo", Read: readContract, PerSocket: 1, Newest: true, Silent: true,
	Order: func(c *market.Contract) feed.Order {
		o := one(int64(c.Event))
		o.Lane = c.Symbol
		return o
	},
}

// Contracts tells when a contract has been listed, delisted or changed, of
// COIN-M too: it is time to ask REST for exchangeInfo. A Gap means the same; the
// first one comes at the beginning.
func Contracts(cfg Config, emit func(c *market.Contract), gap func(g market.Gap)) *feed.Feed[market.Contract] {
	return whole(cfg, contracts, emit, gap)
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
