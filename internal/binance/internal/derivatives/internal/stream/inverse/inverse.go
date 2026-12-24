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

// Package inverse is the streams of COIN-M futures: which there are. How they
// are read is in package futures, and everything else in package feed.
//
// Sizes are numbers of contracts, not of coins: a contract is worth 100 dollars
// for BTC and 10 for all others, as exchangeInfo tells. Volumes in the other
// currency, QuoteVolume, are in coins.
//
// What the exchange has for all of its futures in one stream, such as the
// assets that serve as collateral, is in package linear. There are no orders for
// retail users on this market, and so no RetailDiffs.
//
// @trade and @depth@0ms are not in the documentation of the exchange. In case
// they go away there are AggTrades and SlowDiffs, which bring the same with less
// detail.
package inverse

import (
	"log/slog"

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
	address = "wss://dstream.binance.com/stream"

	// The second copies come from the server of USDⓈ-M, which has the streams of
	// COIN-M too, on two paths. A stream asked for at the wrong one is silent.
	second = "wss://fstream.binance.com"
	public = "/public/stream"
	common = "/market/stream"
)

// Config is what all streams of inverse share.
type Config struct {
	Set     *pool.Set         // of package limiter
	Member  *conductor.Member // inverse
	Log     *slog.Logger      // nil: slog.Default
	Options []wscl.Option     // a proxy, TLS

	URL, Second string // of a test
}

// open opens the streams of one type. path is where they are at the second
// address.
func open[E any](cfg Config, path string, kind feed.Kind[E], emit func(e *E), gap func(g market.Gap)) *feed.Feed[E] {
	if cfg.URL == "" {
		cfg.URL, cfg.Second = address, second
	}
	return feed.Open(feed.Config{
		Host: limiter.InverseStream, URL: cfg.URL, Second: session.Address{Host: limiter.LinearStream, URL: cfg.Second + path},
		Set: cfg.Set, Member: cfg.Member, Log: cfg.Log, Options: cfg.Options,
	}, kind, emit, gap)
}

func noGap(market.Gap) {}

// Trades is every trade. Many contracts have none for minutes, and a hole shows
// only with the next one. So whenever nobody has listened for a while, and at the
// beginning, there is a Gap with Next 0: there may be trades after After.
//
// It can be filled by REST: the last 1000 trades go back twelve minutes for the
// busiest contracts and days for quiet ones, and AggTrades two days.
func Trades(cfg Config, emit func(t *market.Trade), gap func(g market.Gap)) *feed.Feed[market.Trade] {
	return open(cfg, public, futures.Trades(journal.New(cfg.Log).With(journal.Host, limiter.InverseStream)), emit, gap)
}

// AggTrades is the trades of one order at one price put together, 150 ms after
// they were made. It is there in case Trades goes away. A Gap can be filled by
// REST for two days back.
func AggTrades(cfg Config, emit func(t *market.AggTrade), gap func(g market.Gap)) *feed.Feed[market.AggTrade] {
	return open(cfg, common, futures.AggTrades(false), emit, gap)
}

// Diffs is the changes of the order book as they come, every 30 ms or so. They
// go on from a Book of REST; after a Gap a new one is needed. What has been
// missed cannot be asked for again. The first Gap, with Next 0, comes at the
// beginning: ask for the Book after it.
func Diffs(cfg Config, emit func(d *market.Diff), gap func(g market.Gap)) *feed.Feed[market.Diff] {
	return open(cfg, public, futures.Diffs("@depth@0ms"), emit, gap)
}

// SlowDiffs is the same ten times a second. It is there in case Diffs goes
// away.
func SlowDiffs(cfg Config, emit func(d *market.Diff), gap func(g market.Gap)) *feed.Feed[market.Diff] {
	return open(cfg, public, futures.Diffs("@depth@100ms"), emit, gap)
}

// Quotes is the best price of either side with every change of it.
func Quotes(cfg Config, emit func(q *market.Quote)) *feed.Feed[market.Quote] {
	return open(cfg, public, futures.Quotes, emit, noGap)
}

// Liquidations is the largest liquidation of a contract in every second that has
// one, about a second later. The others the exchange does not tell.
//
// Whenever nobody has listened for a while, and at the beginning, there is a Gap
// with Next 0. After is a time there, that of the last one, or -1 if there was
// none. What was missed cannot be asked for again.
func Liquidations(cfg Config, emit func(l *market.Liquidation), gap func(g market.Gap)) *feed.Feed[market.Liquidation] {
	return open(cfg, common, futures.Liquidations, emit, gap)
}

var marks = feed.Kind[market.Mark]{
	Suffix: "@markPrice@1s", Key: feed.Number("E", futures.Milli), PerSocket: 100, Newest: true,
	Read:  func(r *wire.Reader, _ string, m *market.Mark) { futures.ReadMark(r, m) },
	Order: func(m *market.Mark) feed.Order { return futures.One(int64(m.Event)) },
}

// Marks is the mark price, the index and the funding of a contract, once a
// second. The index of a perpetual contract is mostly that of a second ago; see
// IndexPrices.
func Marks(cfg Config, emit func(m *market.Mark)) *feed.Feed[market.Mark] {
	return open(cfg, common, marks, emit, noGap)
}

var indexPrices = feed.Kind[market.Index]{
	Suffix: "@indexPrice", Key: feed.Number("E", futures.Milli), PerSocket: 100, Newest: true,
	Read:  func(r *wire.Reader, _ string, x *market.Index) { futures.ReadIndex(r, x) },
	Order: func(x *market.Index) feed.Order { return futures.One(int64(x.Event)) },
}

// IndexPrices is the price of an index, once a second. Its symbol is that of a
// pair, "BTCUSD", and not of a contract: all contracts of the pair share it.
func IndexPrices(cfg Config, emit func(x *market.Index)) *feed.Feed[market.Index] {
	return open(cfg, common, indexPrices, emit, noGap)
}

var tickers = feed.Kind[market.Ticker]{
	Suffix: "@miniTicker", Key: feed.Number("E", futures.Milli), PerSocket: 100, Newest: true,
	Read:  func(r *wire.Reader, _ string, t *market.Ticker) { futures.ReadTicker(r, t) },
	Order: func(t *market.Ticker) feed.Order { return futures.One(int64(t.Event)) },
}

// Tickers is the price of a contract and what has happened to it in 24 hours,
// whenever that has changed.
func Tickers(cfg Config, emit func(t *market.Ticker)) *feed.Feed[market.Ticker] {
	return open(cfg, common, tickers, emit, noGap)
}

// Contracts tells when a contract has been listed, delisted or changed, of
// USDⓈ-M too: it is time to ask REST for exchangeInfo. A Gap means the same; the
// first one comes at the beginning. It is a stream of the whole market and needs
// no Add.
func Contracts(cfg Config, emit func(c *market.Contract), gap func(g market.Gap)) *feed.Feed[market.Contract] {
	f := open(cfg, common, futures.Contracts("!contractInfo"), emit, gap)
	f.Add(feed.Stream{})
	return f
}
