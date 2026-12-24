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
// The exchange has two paths, and a stream asked for at the wrong one is
// silent without an error. Three of the streams, @trade, @depth@0ms and
// !indexPrice@arr, are not in its documentation. In case they go away there are
// AggTrades and SlowDiffs, which bring the same with less detail, and Index of
// Marks.
package linear

import (
	"log/slog"
	"strings"

	"github.com/pequin/wscl"

	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/stream/internal/futures"
	"github.com/pequin/exmd/internal/binance/internal/feed"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/session"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/conductor"
	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/market"
)

const (
	address = "wss://fstream.binance.com"

	// The two paths there.
	public = "/public/stream"
	common = "/market/stream"

	// The server of COIN-M has all streams of USDⓈ-M too, on one path. It is not
	// in the documentation, so the second copies come from there, and return to
	// the first address if it goes silent.
	second = "wss://dstream.binance.com/stream"
)

// Config is what all streams of linear share.
type Config struct {
	Set     *pool.Set         // of package limiter
	Member  *conductor.Member // linear
	Log     *slog.Logger      // nil: slog.Default
	Options []wscl.Option     // a proxy, TLS

	URL, Second string // of a test
}

func open[E any](cfg Config, path string, kind feed.Kind[E], emit func(e *E), gap func(g market.Gap)) *feed.Feed[E] {
	if cfg.URL == "" {
		cfg.URL, cfg.Second = address, second
	}
	return feed.Open(feed.Config{
		Host: limiter.LinearStream, URL: cfg.URL + path, Second: session.Address{Host: limiter.InverseStream, URL: cfg.Second}, Set: cfg.Set, Member: cfg.Member, Log: cfg.Log, Options: cfg.Options,
	}, kind, emit, gap)
}

// whole opens a stream of the whole market, which has no symbol.
func whole[E any](cfg Config, kind feed.Kind[E], emit func(e *E), gap func(g market.Gap)) *feed.Feed[E] {
	f := open(cfg, common, kind, emit, gap)
	f.Add(feed.Stream{})
	return f
}

func noGap(market.Gap) {}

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
//
// Whenever nobody has listened for a while, and at the beginning, there is a Gap
// with Next 0: there may be trades after After.
func Trades(cfg Config, emit func(t *market.Trade), gap func(g market.Gap)) *feed.Feed[market.Trade] {
	return open(cfg, public, futures.Trades(journal.New(cfg.Log).With(journal.Host, limiter.LinearStream)), emit, gap)
}

// AggTrades is the trades of the order book, those of one order at one price
// put together, up to 150 ms after they were made. It is there in case Trades
// goes away. A Gap can be filled by REST for two days back.
func AggTrades(cfg Config, emit func(t *market.AggTrade), gap func(g market.Gap)) *feed.Feed[market.AggTrade] {
	return open(cfg, common, futures.AggTrades(true), emit, gap)
}

// Diffs is the changes of the order book as they come, every 30 ms or so. They
// go on from a Book of REST; after a Gap a new one is needed. What has been
// missed cannot be asked for again. The first Gap, with Next 0, comes at the
// beginning: ask for the Book after it. Orders for retail users are not in it.
func Diffs(cfg Config, emit func(d *market.Diff), gap func(g market.Gap)) *feed.Feed[market.Diff] {
	return open(cfg, public, futures.Diffs("@depth@0ms"), emit, gap)
}

// SlowDiffs is the same ten times a second. It is there in case Diffs goes
// away.
func SlowDiffs(cfg Config, emit func(d *market.Diff), gap func(g market.Gap)) *feed.Feed[market.Diff] {
	return open(cfg, public, futures.Diffs("@depth@100ms"), emit, gap)
}

// RetailDiffs is the changes, twice a second, of the order book together with
// the orders that only retail users see and meet. Their part is what this book
// has more than the other. It goes on from a Book of its own request of REST.
func RetailDiffs(cfg Config, emit func(d *market.Diff), gap func(g market.Gap)) *feed.Feed[market.Diff] {
	return open(cfg, public, futures.Diffs("@rpiDepth@500ms"), emit, gap)
}

// Quotes is the best price of either side with every change of it.
func Quotes(cfg Config, emit func(q *market.Quote)) *feed.Feed[market.Quote] {
	return open(cfg, public, futures.Quotes, emit, noGap)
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
	return open(cfg, common, futures.Liquidations, emit, gap)
}

var indexes = feed.Kind[market.Index]{
	Suffix: "@compositeIndex", Read: readIndex, Key: feed.Number("E", futures.Milli), PerSocket: 100, Newest: true,
	Order: func(x *market.Index) feed.Order { return futures.One(int64(x.Event)) },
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
		o := futures.One(int64(m.Event))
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

func readMarks(r *wire.Reader, _ string, m *market.Marks) {
	*m = market.Marks{List: m.List[:0]}
	for range r.Array() {
		var x market.Mark
		st := futures.ReadMark(r, &x)
		m.Event = max(m.Event, x.Event)
		if st == ours {
			m.List = append(m.List, x)
		}
	}
}

// indexPrices: all of them come every second at the same time, in some fourteen
// messages, cut anew every second and alike for everybody. Which one it is shows
// by its first index.
var indexPrices = feed.Kind[market.Indexes]{
	Suffix: "!indexPrice@arr", Read: readIndexPrices, PerSocket: 1, Newest: true,
	Order: func(x *market.Indexes) feed.Order {
		o := futures.One(int64(x.Event))
		if len(x.List) == 0 {
			o.Void = true
		} else {
			o.Lane = x.List[0].Symbol
		}
		return o
	},
}

// IndexPrices is the price of every index, once a second, in several lists. It
// is there for many pairs without a contract too, and not for shares, metals
// and currencies. Index of Marks is the same, but often that of a second ago.
func IndexPrices(cfg Config, emit func(x *market.Indexes)) *feed.Feed[market.Indexes] {
	return whole(cfg, indexPrices, emit, noGap)
}

func readIndexPrices(r *wire.Reader, _ string, x *market.Indexes) {
	*x = market.Indexes{List: x.List[:0]}
	for range r.Array() {
		var i market.Index
		futures.ReadIndex(r, &i)
		x.Event = max(x.Event, i.Event)
		x.List = append(x.List, i)
	}
}

// The list comes once a second. The times in it differ, and the newest is that
// of the list.
var tickers = feed.Kind[market.Tickers]{
	Suffix: "!miniTicker@arr", Read: readTickers, PerSocket: 1, Newest: true, Apart: 500 * futures.Milli,
	Order: func(t *market.Tickers) feed.Order {
		o := futures.One(int64(t.Event))
		o.Void = len(t.List) == 0
		return o
	},
}

// Tickers is the prices of the whole market and what has happened to them in
// 24 hours, once a second, of the contracts where something has changed.
func Tickers(cfg Config, emit func(t *market.Tickers)) *feed.Feed[market.Tickers] {
	return whole(cfg, tickers, emit, noGap)
}

func readTickers(r *wire.Reader, _ string, t *market.Tickers) {
	*t = market.Tickers{List: t.List[:0]}
	for range r.Array() {
		var x market.Ticker
		st := futures.ReadTicker(r, &x)
		t.Event = max(t.Event, x.Event)
		if st == ours {
			t.List = append(t.List, x)
		}
	}
}

var assets = feed.Kind[market.Assets]{
	Suffix: "!assetIndex@arr", Read: readAssets, Key: feed.Number("E", futures.Milli), PerSocket: 1, Newest: true,
	Order: func(a *market.Assets) feed.Order { return futures.One(int64(a.Event)) },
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
		o := futures.One(int64(s.Event))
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
		case "e": // "KR_EquityUpdate"; REST calls it KR_EQUITY
			s.Market = strings.ToUpper(strings.TrimSuffix(string(r.Text()), "Update"))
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

// Contracts tells when a contract has been listed, delisted or changed, of
// COIN-M too: it is time to ask REST for exchangeInfo. A Gap means the same; the
// first one comes at the beginning.
func Contracts(cfg Config, emit func(c *market.Contract), gap func(g market.Gap)) *feed.Feed[market.Contract] {
	return whole(cfg, futures.Contracts("!contractInfo"), emit, gap)
}
