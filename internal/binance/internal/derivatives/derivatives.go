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

// Package derivatives is the derivatives of Binance: USDⓈ-M futures, called
// linear, COIN-M futures, called inverse, and options. Say which contracts are
// needed and what of each, and it comes, for as long as the program runs, as in
// package spot; what is said there about order books holds here, too, but that a
// change goes on from another if its Prev is not above Last of that one.
//
// The three markets are one venue because they share their limits and some of
// their data. A market whose part of the Handler is empty is not opened.
package derivatives

import (
	"context"
	"log"
	"log/slog"
	"reflect"
	"time"

	"github.com/pequin/rscl"
	"github.com/pequin/wscl"

	fetchinverse "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/fetch/inverse"
	fetchlinear "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/fetch/linear"
	fetchoptions "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/fetch/options"
	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/query"
	streaminverse "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/stream/inverse"
	streamlinear "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/stream/linear"
	streamoptions "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/stream/options"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/refill"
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

// Data is kinds of data of a contract. What a market does not have is ignored.
type Data uint32

const (
	Trades       Data = 1 << iota // it is on for every contract of which anything is
	Depth                         // the changes of the order book, and snapshots
	RetailDepth                   // linear: the same of the book together with the orders that only retail users see and meet
	Quotes                        // the best prices
	Liquidations                  // futures
	Index                         // futures: what the index is made of; inverse: its price, too
	Interest                      // the open interest; futures: how many are long and short, too
	Payments                      // futures: the prices of delivery; inverse: the payments of funding, too
	Mark                          // inverse and options: the prices that the exchange reckons
	Ticker                        // inverse: the last 24 hours

	All = Trades | Depth | RetailDepth | Quotes | Liquidations | Index | Interest | Payments | Mark | Ticker
)

func (d Data) String() string {
	names := map[Data]string{
		Trades: "trades", Depth: "depth", RetailDepth: "retail depth", Quotes: "quotes", Liquidations: "liquidations",
		Index: "index", Interest: "interest", Payments: "payments", Mark: "mark", Ticker: "ticker",
	}
	if s, ok := names[d]; ok {
		return s
	}
	return "several"
}

// Want is what is wanted of a contract.
//
// From is the first trade that the caller does not have yet: those from there to
// now come in a Refill, as far as the exchange still has them. 0: from now on. It
// counts only when the contract is switched on, and if there has been a later
// one, not even then.
type Want struct {
	Data Data // 0: nothing
	From int64
}

type (
	Contract = fetchlinear.Symbol  // a future that is traded
	Option   = fetchoptions.Symbol // an option that is traded, or will be soon
)

// Handler takes what comes. What has no function is not asked for.
//
// The events of one contract and kind come one by one, in order; others at the
// same time. An event, and what is in it, is valid until the function returns.
// The functions must be quick: as long as one runs, the connection waits. They
// may call Linear, Inverse and Options, but not Close.
//
// Book and RetailBook are snapshots of order books as the exchange has given
// them. since is the changes after it that have been given out already.
//
// Gap tells that something is missing, as soon as that is known. That of Trades is
// ended by a Refill, that of Depth and RetailDepth by the next snapshot. That of
// Liquidations has a time for After and 0 for Next, and nothing ends it.
type Handler struct {
	Linear  Linear
	Inverse Inverse
	Options Options

	// Event takes what goes wrong, warnings and errors, and at slog.LevelInfo what
	// else is worth knowing. The Venue itself writes nothing anywhere. A warning
	// that comes again and again is given once a minute, with the number of those
	// left out. It is called on a goroutine of its own, so it may be slow; Close
	// waits for it. nil: the events go to slog.Default.
	Event func(e journal.Event)
}

// Linear is the events of USDⓈ-M futures.
type Linear struct {
	Contracts func([]Contract) // all that are traded, when something about them has changed

	// Of the contracts that are wanted.
	Trades       func(*market.Trade)
	Agg          func(*market.AggTrade) // instead of Trades, if the exchange does not send them any more
	Refill       func(*market.Refill)
	Diffs        func(*market.Diff)
	Book         func(b *market.Book, since []market.Diff)
	RetailDiffs  func(*market.Diff)
	RetailBook   func(b *market.Book, since []market.Diff)
	Quotes       func(*market.Quote)
	Liquidations func(*market.Liquidation)
	Index        func(*market.Index) // what it is made of
	Interest     func(market.OpenInterest)
	Ratios       func([]market.Ratio)
	Deliveries   func([]market.Delivery)
	Gap          func(d Data, g market.Gap)

	// Of the whole market.
	Marks       func(*market.Marks)
	Tickers     func(*market.Tickers) // those of inverse, too
	IndexPrices func(*market.Indexes)
	Assets      func(*market.Assets)
	Session     func(*market.Session)       // of now
	Sessions    func([]market.Session)      // of a week back and a week ahead
	Fundings    func([]market.Funding)      // the payments
	Terms       func([]market.FundingTerms) // those of inverse, too
	Risks       func([]market.Risk)
	Insurance   func([]market.InsuranceFund)
}

// Inverse is the events of COIN-M futures.
type Inverse struct {
	Contracts func([]Contract)

	// Of the contracts that are wanted.
	Trades       func(*market.Trade)
	Agg          func(*market.AggTrade)
	Refill       func(*market.Refill)
	Diffs        func(*market.Diff)
	Book         func(b *market.Book, since []market.Diff)
	Quotes       func(*market.Quote)
	Liquidations func(*market.Liquidation)
	Index        func(*market.Index) // what it is made of, of a pair
	IndexPrice   func(*market.Index) // of a pair
	Interest     func(market.OpenInterest)
	Ratios       func([]market.Ratio) // of a pair
	Fundings     func([]market.Funding)
	Deliveries   func([]market.Delivery)
	Marks        func(*market.Mark)
	Tickers      func(*market.Ticker)
	Gap          func(d Data, g market.Gap)
}

// Options is the events of options.
//
// A Refill whose Unsent is true is common here: some trades the exchange does not
// send, large lots of them that seem to be made by itself.
type Options struct {
	Contracts func([]Option)

	// Of the options that are wanted.
	Trades   func(*market.Trade)
	Refill   func(*market.Refill)
	Diffs    func(*market.Diff)
	Book     func(b *market.Book, since []market.Diff)
	Quotes   func(*market.Quote)
	Marks    func(*market.OptionMarks)
	Interest func(*market.OpenInterests)
	Gap      func(d Data, g market.Gap)

	// Of the whole market.
	IndexPrices func(*market.Indexes)
	Exercises   func([]market.Exercise)
}

const (
	// ready is how many times the prices of the market have to come before the
	// first contracts are switched on, so that the busiest ones are known;
	// patience is how long to wait for that.
	ready    = 3
	patience = 8 * time.Second

	// linger is how long a contract stays after the exchange has taken it from
	// its list. That of options is longer because hundreds expire together, and
	// every one is checked for trades that have not come.
	linger        = 2 * time.Minute
	optionsLinger = 15 * time.Minute

	// The snapshots that come by REST share a limit with the open interest, and
	// are twenty times as heavy: they go only up to this part of it, unless there
	// is no book at all. Then the open interest is asked for less often for some
	// minutes: it can wait, and changes without a book are lost.
	snapshotShare = 0.5
)

// Venue is the exchange. It is safe for concurrent use.
type Venue struct {
	sink    *journal.Sink // nil: slog.Default
	futures *futures      // nil: not opened
	options *options
}

// clients is how to reach the exchange. A test has others.
type clients struct {
	set     *pool.Set
	linear  fetchlinear.Config
	inverse fetchinverse.Config
	options fetchoptions.Config
	query   query.Config

	streamLinear  streamlinear.Config
	streamInverse streaminverse.Config
	streamOptions streamoptions.Config
}

// Open starts. It does not wait for the network; the first to come is Contracts.
func Open(cfg Config, h Handler) *Venue {
	if cfg.Conductor == nil {
		log.Fatal("derivatives: no Conductor")
	}
	logger, sink := journal.Open(cfg.Level, h.Event)
	set, err := limiter.Open(pool.Config{Dir: cfg.Dir, Reserve: cfg.Reserve, Log: logger})
	if err != nil {
		log.Fatalf("derivatives: %v", err)
	}
	v := open(logger, h, clients{
		set:           set,
		linear:        fetchlinear.Config{Set: set, Log: logger, Options: cfg.HTTP},
		inverse:       fetchinverse.Config{Set: set, Log: logger, Options: cfg.HTTP},
		options:       fetchoptions.Config{Set: set, Log: logger, Options: cfg.HTTP},
		query:         query.Config{Set: set, Log: logger, Options: cfg.WS},
		streamLinear:  streamlinear.Config{Set: set, Member: cfg.Conductor.Join("linear"), Log: logger, Options: cfg.WS},
		streamInverse: streaminverse.Config{Set: set, Member: cfg.Conductor.Join("inverse"), Log: logger, Options: cfg.WS},
		streamOptions: streamoptions.Config{Set: set, Member: cfg.Conductor.Join("options"), Log: logger, Options: cfg.WS},
	})
	v.sink = sink
	return v
}

func open(logger *slog.Logger, h Handler, c clients) *Venue {
	v := &Venue{}
	logger = logger.With(journal.Venue, "derivatives")
	if some(h.Linear) || some(h.Inverse) {
		v.futures = openFutures(h, c, logger)
	}
	if some(h.Options) {
		v.options = openOptions(h.Options, c, logger)
	}
	return v
}

// Close ends it. After it returns, nothing comes any more.
func (v *Venue) Close() {
	if v.futures != nil {
		v.futures.close()
	}
	if v.options != nil {
		v.options.close()
	}
	if v.sink != nil {
		v.sink.Close()
	}
}

// Linear tells which USDⓈ-M futures are wanted and what of each. want is called
// for every contract, now and whenever something about the contracts has changed,
// so one that is new comes by itself. Another call takes the place of this one.
//
// What is not wanted any more ends at once, but for an event or two. A contract
// that the exchange has taken from its list ends a few minutes later.
func (v *Venue) Linear(want func(c *Contract) Want) {
	if v.futures != nil && v.futures.linear != nil {
		v.futures.linear.roster.Follow(want)
	}
}

// Inverse is the same for COIN-M futures.
func (v *Venue) Inverse(want func(c *Contract) Want) {
	if v.futures != nil && v.futures.inverse != nil {
		v.futures.inverse.roster.Follow(want)
	}
}

// Options is the same for options. A new one comes before it is traded, so
// nothing of it is missed.
func (v *Venue) Options(want func(o *Option) Want) {
	if v.options != nil {
		v.options.roster.Follow(want)
	}
}

// some reports whether any function of a handler is there.
func some(handler any) bool { return !reflect.ValueOf(handler).IsZero() }

// or sets a function that is nil. It reports whether it was not.
func or[F any](f *F, other F) bool {
	if reflect.ValueOf(f).Elem().IsNil() {
		*f = other
		return false
	}
	return true
}

func nothing[E any](*E) {}

func noList[E any]([]E) {}

func noBook(*market.Book, []market.Diff) {}

func noGap(Data, market.Gap) {}

// first is From of a Want as package refill takes it.
func first(from int64) int64 {
	if from == 0 {
		return refill.Now
	}
	return from
}

// rest is a call by REST that must not use up the limit.
func rest[T any](ctx context.Context, set *pool.Set, call pool.Call, ask func() (T, error)) (T, error) {
	if err := set.Spare(ctx, call, snapshotShare, false); err != nil {
		var none T
		return none, err
	}
	return ask()
}
