// Copyright 2026 Vasiliy Vdovin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package spot is Binance Spot: say which pairs are needed and what of each, and
// it comes, for as long as the program runs. Connections and their copies, new
// pairs and those that go, holes and how they are closed, the limits of the
// exchange, all that is taken care of here.
//
// It keeps no order books. A snapshot comes at the beginning and whenever a new
// one is needed, and with it the changes that have been given out before it but
// are newer; every change comes at once. So to keep a book: take the snapshot,
// apply what comes with it, then every change to come whose Last is above that of
// the snapshot; after a Gap do not trust it until the next snapshot. Levels that
// the snapshot does not reach may be missing.
package spot

import (
	"context"
	"log"
	"log/slog"
	"reflect"
	"time"

	"github.com/pequin/rscl"
	"github.com/pequin/wscl"

	"github.com/pequin/exmd/internal/binance/internal/feed"
	"github.com/pequin/exmd/internal/binance/internal/poll"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/refill"
	"github.com/pequin/exmd/internal/binance/internal/roster"
	"github.com/pequin/exmd/internal/binance/internal/snapshot"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/fetch"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/limiter"
	list "github.com/pequin/exmd/internal/binance/internal/spot/internal/poll"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/query"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/stream"
	"github.com/pequin/exmd/internal/conductor"
	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/market"
)

// Config is what a Venue is made of.
type Config struct {
	Conductor *conductor.Conductor // the one of the process
	Dir       string               // where to keep the limits as the exchange has corrected them, for this venue alone; "": nowhere
	Reserve   float64              // the part of every limit that is left to other programs of the same IP
	Level     slog.Level           // of the events from which on Handler.Event gets them; 0: slog.LevelInfo
	HTTP      []rscl.Option        // a proxy, TLS
	WS        []wscl.Option
}

// Data is kinds of data of a pair.
type Data uint32

const (
	Trades      Data = 1 << iota // it is on for every pair of which anything is
	Depth                        // the changes of the order book, and snapshots
	Quotes                       // the best prices
	BlockTrades                  // large deals made past the order book, a few a year

	All = Trades | Depth | Quotes | BlockTrades
)

func (d Data) String() string {
	switch d {
	case Trades:
		return "trades"
	case Depth:
		return "depth"
	case Quotes:
		return "quotes"
	case BlockTrades:
		return "block trades"
	default:
		return "several"
	}
}

// Want is what is wanted of a pair.
//
// From is the first trade that the caller does not have yet: those from there to
// now come in a Refill. 0: from now on. It counts only when the pair is switched
// on, and if there has been a later one, not even then.
//
// FromBlock is the same for BlockTrades, which have numbers of their own, from 0
// on. 0: all that have ever been.
type Want struct {
	Data      Data // 0: nothing
	From      int64
	FromBlock int64
}

// Symbol is a pair that is traded.
type Symbol = fetch.Symbol

// Handler takes what comes. What has no function is not asked for.
//
// The events of one pair and kind come one by one, in order; others at the same
// time. An event, and what is in it, is valid until the function returns. The
// functions must be quick: as long as one runs, the connection waits. They may
// call Follow, but not Close.
type Handler struct {
	Symbols     func([]Symbol) // all pairs that are traded, when something about them has changed
	Trades      func(*market.Trade)
	BlockTrades func(*market.Trade)
	Diffs       func(*market.Diff)
	Quotes      func(*market.Quote)
	Tickers     func(*market.Tickers) // of the whole market

	// Book is a snapshot of an order book as the exchange has given it. since is
	// the changes after it that have been given to Diffs already.
	Book func(b *market.Book, since []market.Diff)

	// Gap tells that something is missing, as soon as that is known. That of Trades
	// and BlockTrades is ended by a Refill, that of Depth by the next Book. Quotes
	// have none.
	Gap    func(d Data, g market.Gap)
	Refill func(d Data, r *market.Refill)

	// Event takes what goes wrong, warnings and errors, and at slog.LevelInfo what
	// else is worth knowing. The Venue itself writes nothing anywhere. A warning
	// that comes again and again is given once a minute, with the number of those
	// left out. It is called on a goroutine of its own, so it may be slow; Close
	// waits for it. nil: the events go to slog.Default.
	Event func(e journal.Event)
}

const (
	// ready is how many times the prices of the market have to come before the
	// first pairs are switched on, so that the busiest ones are known; patience is
	// how long to wait for that.
	ready    = 3
	patience = 8 * time.Second

	linger = 2 * time.Minute // of a pair that the exchange does not have any more

	// Trades that are known to be missing are asked for at once: they are few. To
	// look whether any are is worth less than the order books, and block trades are
	// so rare that they wait for all others: only up to such a part of the limit.
	checkShare = 0.5
	blockShare = 0.3
)

// levels is how deep the snapshots are, each step for the books that go on below
// the one before. The first costs a tenth of the second, so when all connections
// have broken, all books are back in two minutes and not in fifteen.
var levels = []int{100, 1000, 7500}

// Venue is the exchange. It is safe for concurrent use.
type Venue struct {
	sink    *journal.Sink // nil: slog.Default
	handler Handler
	data    Data // that there is somebody for
	turns   *turnover

	fetch  *fetch.Client
	query  *query.Client
	list   *list.Poll
	queue  *poll.Queue
	books  *snapshot.Books
	trades *refill.Trades
	blocks *refill.Trades
	roster *roster.Roster[Symbol, Want]

	streams struct {
		trades, blocks *feed.Feed[market.Trade]
		diffs          *feed.Feed[market.Diff]
		quotes         *feed.Feed[market.Quote]
		tickers        *feed.Feed[market.Tickers]
	}
}

// Open starts. It does not wait for the network; the first to come is Symbols.
func Open(cfg Config, h Handler) *Venue {
	if cfg.Conductor == nil {
		log.Fatal("spot: no Conductor")
	}
	logger, sink := journal.Open(cfg.Level, h.Event)
	set, err := limiter.Open(pool.Config{Dir: cfg.Dir, Reserve: cfg.Reserve, Log: logger})
	if err != nil {
		log.Fatalf("spot: %v", err)
	}
	v := open(logger, h, set,
		fetch.Config{Set: set, Log: logger, Options: cfg.HTTP},
		query.Config{Set: set, Log: logger, Options: cfg.WS},
		stream.Config{Set: set, Member: cfg.Conductor.Join("spot"), Log: logger, Options: cfg.WS})
	v.sink = sink
	return v
}

func open(logger *slog.Logger, h Handler, set *pool.Set, fc fetch.Config, qc query.Config, sc stream.Config) *Venue {
	v := &Venue{handler: h, turns: newTurnover(), fetch: fetch.Open(fc), query: query.Open(qc)}
	v.complete()
	logger = logger.With(journal.Venue, "spot")

	v.queue = poll.Open(poll.Config{Set: set, Call: pool.Call{Host: limiter.REST, Name: "depth", Size: 1000}, Log: logger})
	v.books = snapshot.Open(snapshot.Config{
		Queue: v.queue, Ask: v.book, Levels: levels, Log: logger,
		Diff: v.handler.Diffs, Book: v.handler.Book, Gap: func(g market.Gap) { v.handler.Gap(Depth, g) },
	})

	clock := poll.Clock{Set: set, Call: pool.Call{Host: limiter.REST, Name: "exchangeInfo"}}
	trades := func(d Data, source refill.Source, latest func(context.Context) ([]market.Ticker, error), emit func(*market.Trade)) *refill.Trades {
		return refill.Open(refill.Config{
			Parallel: 5, Clock: clock, Log: logger, Source: source, Latest: latest,
			Unbroken: func(symbol string, from, to time.Time) bool {
				if d == BlockTrades {
					return v.streams.blocks.Unbroken(symbol, from, to)
				}
				return v.streams.trades.Unbroken(symbol, from, to)
			},
			Trade: emit, Refill: func(r *market.Refill) { v.handler.Refill(d, r) }, Gap: func(g market.Gap) { v.handler.Gap(d, g) },
		})
	}
	waits := func(name string, share float64, source refill.Source) refill.Source {
		return func(ctx context.Context, symbol string, after, next int64) (refill.Found, error) {
			if next == 0 { // else it is known that some are missing
				if err := set.Spare(ctx, pool.Call{Host: limiter.Query, Name: name}, share, false); err != nil {
					return refill.Found{}, err
				}
			}
			return source(ctx, symbol, after, next)
		}
	}
	v.trades = trades(Trades, waits("trades.historical", checkShare, v.history), v.latest, v.handler.Trades)
	v.blocks = trades(BlockTrades, waits("blockTrades.historical", blockShare, refill.FromHistory(v.query.BlockTrades, nil)), nil, v.handler.BlockTrades)

	// The streams do not come before a pair is added, but for the prices.
	v.streams.trades = stream.Trades(sc, func(t *market.Trade) { v.books.Trade(t); v.trades.Trade(t) }, v.trades.Gap)
	v.streams.blocks = stream.BlockTrades(sc, v.blocks.Trade, v.blocks.Gap)
	v.streams.diffs = stream.Diffs(sc, v.books.Diff, v.books.Gap)
	v.streams.quotes = stream.Quotes(sc, v.handler.Quotes)

	v.roster = roster.Open(roster.Config[Symbol, Want]{
		Name: func(s *Symbol) string { return s.Symbol }, Data: v.wanted, Set: v.set, Ready: v.turns.ready, Linger: linger,
		Gone: func(s *Symbol) { v.trades.Look(s.Symbol) }, // the last ones may have not come
		Back: func(s *Symbol) { // nobody knows what has happened to its book
			v.books.Gap(market.Gap{Symbol: s.Symbol})
			v.trades.Look(s.Symbol)
		},
		List: func(all []Symbol) { v.turns.learn(all); v.handler.Symbols(all) },
	})
	v.list = list.Open(list.Config{Set: set, Client: v.fetch, Log: logger}, v.roster.Update)
	v.streams.tickers = stream.Tickers(sc, func(t *market.Tickers) {
		v.list.Tickers(t)
		v.turns.take(t)
		v.handler.Tickers(t)
	})
	return v
}

// complete puts in functions that do nothing for those that are missing, and
// finds out for which data there is somebody.
func (v *Venue) complete() {
	h := &v.handler
	if h.Trades != nil || h.Refill != nil {
		v.data |= Trades
	}
	if h.Diffs != nil || h.Book != nil {
		v.data |= Depth
	}
	if h.Quotes != nil {
		v.data |= Quotes
	}
	if h.BlockTrades != nil {
		v.data |= BlockTrades
	}
	or(&h.Symbols, func([]Symbol) {})
	or(&h.Trades, func(*market.Trade) {})
	or(&h.BlockTrades, func(*market.Trade) {})
	or(&h.Diffs, func(*market.Diff) {})
	or(&h.Quotes, func(*market.Quote) {})
	or(&h.Tickers, func(*market.Tickers) {})
	or(&h.Book, func(*market.Book, []market.Diff) {})
	or(&h.Gap, func(Data, market.Gap) {})
	or(&h.Refill, func(Data, *market.Refill) {})
}

// or sets a function that is nil.
func or[F any](f *F, other F) {
	if reflect.ValueOf(f).Elem().IsNil() {
		*f = other
	}
}

// Close ends it. After it returns, nothing comes any more.
func (v *Venue) Close() {
	v.turns.timer.Stop()
	v.list.Close()
	v.roster.Close()
	for _, x := range []interface{ Close() }{
		v.streams.tickers, v.streams.trades, v.streams.blocks, v.streams.diffs, v.streams.quotes,
		v.queue, v.trades, v.blocks, v.query, v.fetch,
	} {
		x.Close()
	}
	if v.sink != nil {
		v.sink.Close()
	}
}

// Follow tells which pairs are wanted and what of each. want is called for every
// pair, now and whenever something about the pairs has changed, so one that is
// new comes by itself. Another Follow takes the place of this one.
//
// What is not wanted any more ends at once, but for an event or two. A pair that
// the exchange has taken from its list ends two minutes later.
func (v *Venue) Follow(want func(s *Symbol) Want) { v.roster.Follow(want) }

func (v *Venue) wanted(w Want) uint32 {
	d := w.Data & v.data
	if d != 0 {
		d |= Trades // the price tells when a new snapshot is needed
	}
	return uint32(d)
}

// set switches kinds of data on and off for a pair.
func (v *Venue) set(s *Symbol, w Want, on, off uint32) {
	name := s.Symbol
	weight := v.turns.of(name)
	roster.Bits(on, func(bit uint32) {
		x := feed.Stream{Symbol: name}
		switch Data(bit) {
		case Trades:
			from := w.From
			if from == 0 {
				from = refill.Now
			}
			v.trades.Add(name, from, weight)
			v.streams.trades.Add(x)
		case Depth:
			v.books.Add(name, weight, false)
			v.streams.diffs.Add(x)
		case Quotes:
			v.streams.quotes.Add(x)
		case BlockTrades:
			v.blocks.Add(name, w.FromBlock, weight)
			v.streams.blocks.Add(x)
		}
	})
	roster.Bits(off, func(bit uint32) {
		switch Data(bit) {
		case Trades:
			v.streams.trades.Remove(name)
			v.trades.Remove(name)
		case Depth:
			v.streams.diffs.Remove(name)
			v.books.Remove(name)
		case Quotes:
			v.streams.quotes.Remove(name)
		case BlockTrades:
			v.streams.blocks.Remove(name)
			v.blocks.Remove(name)
		}
	})
}

// book asks for a snapshot, by WS-API if REST does not work.
func (v *Venue) book(ctx context.Context, symbol string, levels int) (*market.Book, error) {
	b, err := v.fetch.Book(ctx, symbol, levels)
	if err == nil || ctx.Err() != nil || poll.Refused(err) {
		return b, err
	}
	return v.query.Book(ctx, symbol, levels)
}

// latest asks for the last trades of all pairs.
func (v *Venue) latest(ctx context.Context) ([]market.Ticker, error) {
	l, err := v.fetch.Tickers(ctx)
	if err == nil || ctx.Err() != nil || poll.Refused(err) {
		return l, err
	}
	return v.query.Tickers(ctx)
}

// history asks for trades that are missing. If WS-API does not work, REST has the
// last thousand.
func (v *Venue) history(ctx context.Context, symbol string, after, next int64) (refill.Found, error) {
	f, err := refill.FromHistory(v.query.History, v.query.Trades)(ctx, symbol, after, next)
	if err == nil || ctx.Err() != nil || poll.Refused(err) {
		return f, err
	}
	if f, e := refill.FromRecent(v.fetch.Trades, 1000)(ctx, symbol, after, next); e == nil && !f.Lost && !f.Behind {
		return f, nil
	}
	return refill.Found{}, err
}
