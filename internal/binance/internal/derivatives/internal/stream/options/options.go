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

// Package options is the streams of options: which there are and how to read
// them. Everything else, the connections, the two copies, the moves, is in
// package feed.
//
// An option is called "BTC-261225-50000-C" and the asset that it is about, its
// Underlying, "BTCUSDT". Prices are for one contract, and sizes are numbers of
// contracts; Unit of the Symbol in package fetch/options tells how many coins
// that is. Only the open interest is in coins.
//
// Trades and Marks come by the asset, and Quotes for the whole market, so options
// that are listed anew need no Add. Diffs and OpenInterest do need one, and a
// Remove after the expiry: the exchange does not tell of it, see Contracts.
//
// !optionBookTicker is not in the documentation of the exchange. In case it goes
// away there is SymbolQuotes, the same for every option by itself. There is no
// stream of liquidations.
package options

import (
	"log/slog"
	"strings"
	"time"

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
	"github.com/pequin/exmd/internal/stamp"
)

const (
	// Options have no server of their own: they are on that of USDⓈ-M, and the
	// same on another one, which is not in the documentation. The second copies
	// come from there, and return to the first address if it goes silent.
	address = "wss://fstream.binance.com"
	second  = "wss://fstream.binance.info"

	// The two paths at either. A stream asked for at the wrong one is silent.
	public = "/public/stream"
	common = "/market/stream"
)

// perSocket is for streams of single options, 1600 and more in all. The exchange
// takes 1024 on a connection, though its documentation says 200.
const perSocket = 500

// Config is what all streams of options share.
type Config struct {
	Set     *pool.Set         // of package limiter
	Member  *conductor.Member // options
	Log     *slog.Logger      // nil: slog.Default
	Options []wscl.Option     // a proxy, TLS

	URL, Second string // of a test
}

func open[E any](cfg Config, path string, kind feed.Kind[E], emit func(e *E), gap func(g market.Gap)) *feed.Feed[E] {
	if cfg.URL == "" {
		cfg.URL, cfg.Second = address, second
	}
	return feed.Open(feed.Config{
		Host: limiter.LinearStream, URL: cfg.URL + path, Second: session.Address{Host: limiter.OptionsStream, URL: cfg.Second + path},
		Set: cfg.Set, Member: cfg.Member, Log: cfg.Log, Options: cfg.Options,
	}, kind, emit, gap)
}

// whole opens a stream of the whole market, which has no symbol.
func whole[E any](cfg Config, path string, kind feed.Kind[E], emit func(e *E), gap func(g market.Gap)) *feed.Feed[E] {
	f := open(cfg, path, kind, emit, gap)
	f.Add(feed.Stream{})
	return f
}

func noGap(market.Gap) {}

// trades: every option has numbers of its own.
func trades(log *slog.Logger) feed.Kind[market.Trade] {
	return feed.Kind[market.Trade]{
		Suffix: "@optionTrade", PerSocket: 100, Silent: true,
		Read: func(r *wire.Reader, _ string, t *market.Trade) { readTrade(r, t, log) },
		Order: func(t *market.Trade) feed.Order {
			o := futures.One(t.ID)
			o.Lane = t.Symbol
			return o
		},
	}
}

// Trades is every trade of the options about an asset, "BTCUSDT". Block trades
// are in it, and in the numbers of the others.
//
// Most options trade a few times a day. So there are two kinds of Gap. One is
// that of an option: numbers are missing before a trade that has come. REST has
// the last 100 trades of every option, hours of the busiest one. The other has
// Next 0 and the asset for a Symbol: nobody has listened for a while, and any of
// its options may have traded. Tickers of package fetch/options tells which: those
// whose Event is not before the last trade that has come. The first Gap of this
// kind comes at the beginning, when nothing is missing yet.
func Trades(cfg Config, emit func(t *market.Trade), gap func(g market.Gap)) *feed.Feed[market.Trade] {
	return open(cfg, public, trades(journal.New(cfg.Log).With(journal.Host, limiter.LinearStream)), emit, gap)
}

var tradeFields = wire.Need("E", "T", "s", "t", "p", "q", "X", "m")

func readTrade(r *wire.Reader, t *market.Trade, log *slog.Logger) {
	*t = market.Trade{}
	unknown := ""
	for name := range r.Object(tradeFields) {
		switch name {
		case "E":
			t.Event = r.Milli()
		case "T":
			t.Time = r.Milli()
		case "s":
			t.Symbol = string(r.Text())
		case "t":
			t.ID = r.Int()
		case "p":
			t.Price = r.Decimal()
		case "q":
			t.Size = r.Decimal()
		case "X":
			switch x := r.Text(); string(x) {
			case "MARKET":
			case "BLOCK":
				t.Kind = market.Block
			default:
				t.Kind, unknown = market.Other, string(x)
			}
		case "m":
			t.Taker = futures.Taker(r.Bool())
		}
	}
	if t.Kind == market.Other {
		log.Warn(journal.Unfamiliar, journal.Stream, "@optionTrade", journal.Code, unknown, "symbol", t.Symbol, "id", t.ID)
	}
}

var diffs = func() feed.Kind[market.Diff] {
	k := futures.Diffs("@depth@100ms")
	k.PerSocket = perSocket
	return k
}()

// Diffs is the changes of the order book of an option, "BTC-261225-50000-C", ten
// times a second if there are any. They go on from a Book of REST; after a Gap a
// new one is needed. What has been missed cannot be asked for again. The first
// Gap, with Next 0, comes at the beginning: ask for the Book after it.
func Diffs(cfg Config, emit func(d *market.Diff), gap func(g market.Gap)) *feed.Feed[market.Diff] {
	return open(cfg, public, diffs, emit, gap)
}

var quotes = futures.AllQuotes("!optionBookTicker")

// Quotes is the best price of either side of every option with every change of
// it. An empty side is common. At the expiry both become empty.
func Quotes(cfg Config, emit func(q *market.Quote)) *feed.Feed[market.Quote] {
	return whole(cfg, public, quotes, emit, noGap)
}

var symbolQuotes = func() feed.Kind[market.Quote] {
	k := futures.Quotes
	k.PerSocket = perSocket
	return k
}()

// SymbolQuotes is the same for the options given to Add. It is there in case
// Quotes goes away.
func SymbolQuotes(cfg Config, emit func(q *market.Quote)) *feed.Feed[market.Quote] {
	return open(cfg, public, symbolQuotes, emit, noGap)
}

// first is the order of a list, by the time in its first element: that is what
// the Key finds.
func first(n int, time func() stamp.Time) feed.Order {
	if n == 0 {
		return feed.Order{Void: true}
	}
	return futures.One(int64(time()))
}

var marks = feed.Kind[market.OptionMarks]{
	Suffix: "@optionMarkPrice", Read: readMarks, Key: feed.Number("E", futures.Milli), PerSocket: 100, Newest: true,
	Order: func(m *market.OptionMarks) feed.Order {
		return first(len(m.List), func() stamp.Time { return m.List[0].Event })
	},
}

// Marks is the mark price, the index, the volatility and more of all options
// about an asset, "BTCUSDT", once a second.
//
// Theta and Gamma are reckoned from the mean of the volatilities of the best
// prices if there are both, mostly. Where they are not 0, that volatility is
// Volatility times the gamma of the formula by Gamma.
func Marks(cfg Config, emit func(m *market.OptionMarks)) *feed.Feed[market.OptionMarks] {
	return open(cfg, common, marks, emit, noGap)
}

var markFields = wire.Need("s", "mp", "E", "i", "P", "hl", "ll", "vo", "rf", "t", "g")

func readMarks(r *wire.Reader, _ string, m *market.OptionMarks) {
	*m = market.OptionMarks{List: m.List[:0]}
	for range r.Array() {
		var x market.OptionMark
		for name := range r.Object(markFields) {
			switch name {
			case "s":
				x.Symbol = string(r.Text())
			case "mp":
				x.Price = r.Decimal()
			case "E":
				x.Event = r.Milli()
			case "i":
				x.Index = r.Decimal()
			case "P":
				x.Settle = r.Decimal()
			case "hl":
				x.High = r.Decimal()
			case "ll":
				x.Low = r.Decimal()
			case "vo":
				x.Volatility = r.Decimal()
			case "rf":
				x.Rate = r.Decimal()
			case "t":
				x.Theta = r.Decimal()
			case "g":
				x.Gamma = r.Decimal()
			}
		}
		m.Event = max(m.Event, x.Event)
		m.List = append(m.List, x)
	}
}

const interest = "@optionOpenInterest"

var openInterest = feed.Kind[market.OpenInterests]{
	Suffix: interest, Read: readInterest, Key: feed.Number("E", futures.Milli), PerSocket: 100, Newest: true,
	Name: func(series string) string {
		asset, date, _ := strings.Cut(strings.ToLower(series), "@")
		return asset + interest + "@" + date
	},
	Order: func(o *market.OpenInterests) feed.Order {
		return first(len(o.List), func() stamp.Time { return o.List[0].Time })
	},
}

// Series is what OpenInterest is asked for: all options about an asset that
// expire on one day, "BTCUSDT@261225".
func Series(underlying string, expiry stamp.Time) string {
	return underlying + "@" + time.Unix(0, int64(expiry)).UTC().Format("060102")
}

// OpenInterest is the open interest of all options of a Series, once a minute.
// It is in coins, and trades are in contracts.
func OpenInterest(cfg Config, emit func(o *market.OpenInterests)) *feed.Feed[market.OpenInterests] {
	return open(cfg, common, openInterest, emit, noGap)
}

var interestFields = wire.Need("E", "s", "o")

func readInterest(r *wire.Reader, _ string, o *market.OpenInterests) {
	*o = market.OpenInterests{List: o.List[:0]}
	for range r.Array() {
		var x market.OpenInterest
		for name := range r.Object(interestFields) {
			switch name {
			case "E":
				x.Time = r.Milli()
			case "s":
				x.Symbol = string(r.Text())
			case "o":
				// The exchange has added it up in binary. With 8 places the
				// tail of that would show from some 100 000 on.
				x.Size = r.Rounded(6)
			}
		}
		o.Event = max(o.Event, x.Time)
		o.List = append(o.List, x)
	}
}

var indexPrices = feed.Kind[market.Indexes]{
	Suffix: "!index@arr", Read: readIndexPrices, Key: feed.Number("E", futures.Milli), PerSocket: 1, Newest: true,
	Order: func(x *market.Indexes) feed.Order {
		return first(len(x.List), func() stamp.Time { return x.List[0].Event })
	},
}

// IndexPrices is the prices of the assets, once a second, of those without
// options now too. Gold, silver and oil are only here.
func IndexPrices(cfg Config, emit func(x *market.Indexes)) *feed.Feed[market.Indexes] {
	return whole(cfg, common, indexPrices, emit, noGap)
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

// Contracts tells when trading of an option begins. REST has the option in
// exchangeInfo before that, as one that is pending; if it is not known yet, ask
// again. A Gap means the same; the first one comes at the beginning.
//
// It does not tell when options expire: that is Expiry of the Symbol, and it
// takes a second or two until the last events are there.
func Contracts(cfg Config, emit func(c *market.Contract), gap func(g market.Gap)) *feed.Feed[market.Contract] {
	return whole(cfg, common, futures.Contracts("!optionSymbol"), emit, gap)
}
