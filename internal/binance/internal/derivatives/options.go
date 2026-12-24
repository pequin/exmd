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

package derivatives

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"

	fetchoptions "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/fetch/options"
	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/limiter"
	polloptions "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/poll/options"
	streamoptions "github.com/pequin/exmd/internal/binance/internal/derivatives/internal/stream/options"
	"github.com/pequin/exmd/internal/binance/internal/feed"
	"github.com/pequin/exmd/internal/binance/internal/poll"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/refill"
	"github.com/pequin/exmd/internal/binance/internal/roster"
	"github.com/pequin/exmd/internal/binance/internal/snapshot"
	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/market"
)

// The snapshots of options: most books are complete with the first number. The
// exchange may give one that is a second old.
var optionLevels = []int{50, 1000}

const optionLead = time.Second

// optionChecks is up to which part of the limit options are checked for trades that
// have not come. After a new start that is hundreds of them, and the order books
// are worth more.
const optionChecks = 0.4

// options is the market of options.
type options struct {
	h    Options
	data Data

	fetch  *fetchoptions.Client
	poll   *polloptions.Poll
	queue  *poll.Queue
	trades *refill.Trades
	books  *snapshot.Books
	roster *roster.Roster[Option, Want]
	stops  []func()

	streams struct {
		trades *feed.Feed[market.Trade]
		diffs  *feed.Feed[market.Diff]
		marks  *feed.Feed[market.OptionMarks]
		open   *feed.Feed[market.OpenInterests]
	}
	chosen sync.Map // Data by option
	spare  *spare   // of Quotes
	last   quotes

	// Of the roster.
	assets map[string]int // how many options need the trades of an asset
	marked map[string]int // and the marks
	series map[string]int // and the open interest of a series

	mu     sync.Mutex
	alive  map[string]bool            // assets whose trades come
	of     map[string]string          // the asset of an option whose trades are wanted
	about  map[string]map[string]bool // and the other way round
	ranks  map[string]int64
	ranked sync.Once
	ready  chan struct{}
	timer  *time.Timer
}

func openOptions(h Options, c clients, logger *slog.Logger) *options {
	o := &options{
		h: h, fetch: fetchoptions.Open(c.options),
		assets: map[string]int{}, marked: map[string]int{}, series: map[string]int{},
		alive: map[string]bool{}, of: map[string]string{}, about: map[string]map[string]bool{}, ranks: map[string]int64{}, ready: make(chan struct{}),
	}
	o.timer = time.AfterFunc(patience, func() { o.ranked.Do(func() { close(o.ready) }) })
	for data, is := range map[Data]bool{
		Trades:   oneOf(or(&o.h.Trades, nothing[market.Trade]), or(&o.h.Refill, nothing[market.Refill])),
		Depth:    oneOf(or(&o.h.Diffs, nothing[market.Diff]), or(&o.h.Book, noBook)),
		Quotes:   or(&o.h.Quotes, nothing[market.Quote]),
		Mark:     or(&o.h.Marks, nothing[market.OptionMarks]),
		Interest: or(&o.h.Interest, nothing[market.OpenInterests]),
	} {
		if is {
			o.data |= data
		}
	}
	or(&o.h.Contracts, noList[Option])
	or(&o.h.Gap, noGap)

	logger = logger.With("market", "options")
	clock := poll.Clock{Set: c.set, Call: pool.Call{Host: limiter.Options, Name: "exchangeInfo"}}
	o.queue = poll.Open(poll.Config{Set: c.set, Call: pool.Call{Host: limiter.Options, Name: "depth", Size: optionLevels[0]}, Log: logger})
	o.books = snapshot.Open(snapshot.Config{
		Queue: o.queue, Ask: o.fetch.Book, Levels: optionLevels, Lead: optionLead, Blank: true, Log: logger,
		Diff: o.h.Diffs, Book: o.h.Book, Gap: func(g market.Gap) { o.h.Gap(Depth, g) },
	})
	const recent, blocks = 100, 500 // the most that the exchange tells
	source := refill.Marked(refill.FromRecent(o.fetch.Trades, recent), func(ctx context.Context) ([]market.Trade, error) { return o.fetch.BlockTrades(ctx, blocks) })
	o.trades = refill.Open(refill.Config{
		Source: func(ctx context.Context, symbol string, after, next int64) (refill.Found, error) {
			if next == 0 { // else it is known that some are missing
				if err := c.set.Spare(ctx, pool.Call{Host: limiter.Options, Name: "trades"}, optionChecks, false); err != nil {
					return refill.Found{}, err
				}
			}
			return source(ctx, symbol, after, next)
		},
		Parallel: 5, Clock: clock, Log: logger, Unbroken: o.unbroken,
		Trade: o.h.Trades, Refill: o.h.Refill, Gap: func(g market.Gap) { o.h.Gap(Trades, g) },
	})
	o.roster = roster.Open(roster.Config[Option, Want]{
		Name: func(x *Option) string { return x.Symbol }, Data: o.need, List: o.list, Set: o.set, Linger: optionsLinger, Ready: o.ready,
		Gone: func(x *Option) { o.trades.Look(x.Symbol) }, // it has expired, and the last trades may have not come
		Back: func(x *Option) {
			o.books.Gap(market.Gap{Symbol: x.Symbol})
			o.trades.Look(x.Symbol)
		},
		Forget: o.forget,
	})
	o.poll = polloptions.Open(polloptions.Config{Set: c.set, Client: o.fetch, Log: logger}, polloptions.Handler{
		Symbols: o.roster.Update, Exercises: h.Exercises, Tickers: o.tickers,
	})

	// !optionBookTicker is of the whole market: that it is silent for so long is
	// proof enough.
	o.spare = newSpare(logger.With(journal.Stream, "!optionBookTicker"), func() streams { return streamoptions.SymbolQuotes(c.streamOptions, o.quote) }, nil)

	o.streams.trades = streamoptions.Trades(c.streamOptions, func(t *market.Trade) { o.books.Trade(t); o.trades.Trade(t) }, o.gap)
	o.streams.diffs = streamoptions.Diffs(c.streamOptions, o.books.Diff, o.books.Gap)
	o.streams.marks = streamoptions.Marks(c.streamOptions, o.marks)
	o.streams.open = streamoptions.OpenInterest(c.streamOptions, o.interest)
	for _, x := range []interface{ Close() }{o.streams.trades, o.streams.diffs, o.streams.marks, o.streams.open} {
		o.stops = append(o.stops, x.Close)
	}
	o.stops = append(o.stops, streamoptions.Contracts(c.streamOptions, o.poll.Contract, func(market.Gap) { o.poll.Contract(nil) }).Close)
	if h.Quotes != nil {
		f := streamoptions.Quotes(c.streamOptions, func(q *market.Quote) {
			o.spare.events.Add(1)
			if o.has(q.Symbol, Quotes) {
				o.quote(q)
			}
		})
		o.stops = append(o.stops, f.Close)
		o.spare.over(f, func() string { return "" }) // it is one for the whole market
	}
	if h.IndexPrices != nil {
		o.stops = append(o.stops, streamoptions.IndexPrices(c.streamOptions, h.IndexPrices).Close)
	}
	return o
}

func (o *options) close() {
	o.timer.Stop()
	o.roster.Close()
	o.poll.Close()
	o.spare.close()
	for _, stop := range o.stops {
		stop()
	}
	o.queue.Close()
	o.trades.Close()
	o.fetch.Close()
}

func (o *options) need(w Want) uint32 {
	d := w.Data & o.data
	if d != 0 {
		d |= Trades // the price tells when a new snapshot is needed
	}
	return uint32(d)
}

func (o *options) has(symbol string, d Data) bool {
	x, ok := o.chosen.Load(symbol)
	return ok && x.(Data)&d != 0
}

// list takes the options of the exchange, before anything is switched.
func (o *options) list(all []Option) {
	for i := range all {
		if !all[i].Pending {
			o.books.Ready(all[i].Symbol)
		}
	}
	o.h.Contracts(all)
}

// forget lets go of an option that has expired: hundreds do every day.
func (o *options) forget(x *Option) {
	o.trades.Forget(x.Symbol)
	o.books.Forget(x.Symbol)
	o.chosen.Delete(x.Symbol)
	o.last.forget(x.Symbol)
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.ranks, x.Symbol)
}

// tickers tells when every option has last traded, and how much.
func (o *options) tickers(all []market.Ticker) {
	o.mu.Lock()
	for i := range all {
		o.ranks[all[i].Symbol] = int64(all[i].QuoteVolume.Float64())
	}
	o.mu.Unlock()
	o.ranked.Do(func() { close(o.ready) })
	for i := range all {
		o.trades.Traded(all[i].Symbol, all[i].Event)
	}
}

// gap takes a Gap of the trades. That of an asset tells that its stream works
// now; which options have traded before, Tickers tells.
func (o *options) gap(g market.Gap) {
	o.trades.Gap(g)
	if g.Next != 0 {
		return
	}
	o.mu.Lock()
	o.alive[g.Symbol] = true
	for name := range o.about[g.Symbol] {
		o.trades.Begun(name)
	}
	o.mu.Unlock()
	o.poll.Gap(g)
}

func (o *options) unbroken(symbol string, from, to time.Time) bool {
	o.mu.Lock()
	asset := o.of[symbol]
	o.mu.Unlock()
	return o.streams.trades.Unbroken(asset, from, to)
}

// marks and interest give out what is wanted of a list.
func (o *options) marks(m *market.OptionMarks) {
	m.List = slices.DeleteFunc(m.List, func(x market.OptionMark) bool { return !o.has(x.Symbol, Mark) })
	if len(m.List) > 0 {
		o.h.Marks(m)
	}
}

func (o *options) interest(l *market.OpenInterests) {
	l.List = slices.DeleteFunc(l.List, func(x market.OpenInterest) bool { return !o.has(x.Symbol, Interest) })
	if len(l.List) > 0 {
		o.h.Interest(l)
	}
}

// quote gives out a quote. As long as two streams bring them, only the newer ones.
func (o *options) quote(q *market.Quote) {
	if o.spare.on.Load() && !o.last.newer(q) {
		return
	}
	o.h.Quotes(q)
}

// quotes is the numbers of the last quotes.
type quotes struct {
	sync.Mutex
	last map[string]int64
}

func (l *quotes) newer(q *market.Quote) bool {
	l.Lock()
	defer l.Unlock()
	if l.last == nil {
		l.last = map[string]int64{}
	}
	if q.ID <= l.last[q.Symbol] {
		return false
	}
	l.last[q.Symbol] = q.ID
	return true
}

func (l *quotes) forget(symbol string) {
	l.Lock()
	defer l.Unlock()
	delete(l.last, symbol)
}

// share adds one who needs a stream, or takes one away, and calls add for the
// first and remove for the last one.
func share[E any](count map[string]int, f *feed.Feed[E], name string, on bool) {
	if on {
		if count[name]++; count[name] == 1 {
			f.Add(feed.Stream{Symbol: name})
		}
		return
	}
	if count[name]--; count[name] == 0 {
		delete(count, name)
		f.Remove(name)
	}
}

func (o *options) set(x *Option, w Want, on, off uint32) {
	name, asset := x.Symbol, x.Underlying
	o.chosen.Store(name, w.Data&o.data)
	o.mu.Lock()
	weight := o.ranks[name]
	o.mu.Unlock()
	roster.Bits(on|off, func(bit uint32) {
		is := on&bit != 0
		switch Data(bit) {
		case Trades:
			o.mu.Lock()
			if is {
				o.of[name] = asset
				if o.about[asset] == nil {
					o.about[asset] = map[string]bool{}
				}
				o.about[asset][name] = true
				o.trades.Add(name, first(w.From), weight)
				if o.alive[asset] {
					o.trades.Begun(name)
				}
			} else {
				delete(o.of, name)
				delete(o.about[asset], name)
				o.trades.Remove(name)
				if o.assets[asset] == 1 {
					delete(o.alive, asset)
				}
			}
			o.mu.Unlock()
			share(o.assets, o.streams.trades, asset, is)
		case Depth:
			if is {
				o.books.Add(name, weight, x.Pending)
				o.streams.diffs.Add(feed.Stream{Symbol: name})
			} else {
				o.streams.diffs.Remove(name)
				o.books.Remove(name)
			}
		case Quotes:
			o.spare.set(name, is)
		case Mark:
			share(o.marked, o.streams.marks, asset, is)
		case Interest:
			share(o.series, o.streams.open, streamoptions.Series(asset, x.Expiry), is)
		}
	})
}
