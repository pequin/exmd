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

// Package options asks REST again and again for what the streams of options do
// not bring: which options there are, how those that have expired have ended, and
// after a hole in the trades, which options have traded meanwhile.
//
// Every request is about all options at once, so there is nothing to follow.
package options

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/fetch/options"
	"github.com/pequin/exmd/internal/binance/internal/derivatives/internal/limiter"
	"github.com/pequin/exmd/internal/binance/internal/poll"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

// Symbol is an option that is traded, or will be soon.
type Symbol = options.Symbol

// Client is an *options.Client.
type Client interface {
	Symbols(ctx context.Context) ([]Symbol, error)
	Exercises(ctx context.Context, limit int) ([]market.Exercise, error)
	Tickers(ctx context.Context) ([]market.Ticker, error)
}

var _ Client = (*options.Client)(nil)

// Config is what a Poll is made of.
type Config struct {
	Set    *pool.Set    // of package limiter, the one that the client has
	Client Client       // an *options.Client
	Log    *slog.Logger // nil: slog.Default
}

// Handler takes what comes. What has no function is not asked for, except
// Symbols, which the limits depend on.
//
// Calls of one function come one after another, those of others at the same time,
// and the first ones maybe before Open returns. Do not change what is given.
type Handler struct {
	Symbols   func([]Symbol)          // all of them, when something about them has changed
	Exercises func([]market.Exercise) // each of them once; the first ones are those of the last days
	Tickers   func([]market.Ticker)   // at the beginning, after a hole in Trades, and every 10 minutes: the stream does not bring all trades
}

const (
	symbolsEvery  = time.Minute
	tickersEvery  = 10 * time.Minute
	mostExercises = 2000

	// together is how long to wait after a Gap for those of the other assets.
	together = time.Second
)

var (
	// changed is when to ask for the options after one has been listed: REST is
	// some 10 seconds behind the stream.
	changed = []time.Duration{0, 10 * time.Second, 20 * time.Second}

	// ended is when to ask for how options have ended, after their expiry.
	ended = []time.Duration{
		5 * time.Second, 15 * time.Second, 30 * time.Second, 60 * time.Second, 120 * time.Second, 5 * time.Minute, 15 * time.Minute,
	}
)

// Poll asks. It is safe for concurrent use.
type Poll struct {
	clock   poll.Clock
	queue   *poll.Queue
	event   atomic.Int64 // when an option was listed, a stamp.Time
	symbols *poll.Row
	tickers *poll.Row // nil: not asked for

	mu     sync.Mutex
	broken time.Time // the last Gap that Tickers has not been asked for after
	asked  time.Time // when Tickers was asked for last
}

// Open starts to ask.
func Open(cfg Config, h Handler) *Poll {
	log := journal.New(cfg.Log).With(journal.Venue, "derivatives")
	call := pool.Call{Host: limiter.Options, Name: "exchangeInfo"}
	p := &Poll{clock: poll.Clock{Set: cfg.Set, Call: call}, queue: poll.Open(poll.Config{Set: cfg.Set, Call: call, Log: log})}

	x := &exercises{client: cfg.Client, log: log, give: h.Exercises, turns: poll.Turns{Clock: p.clock}, waiting: map[stamp.Time]map[string]bool{}}
	if h.Exercises != nil {
		x.row = p.queue.Add("exercises", x.plan, x.ask)
	}
	if h.Tickers != nil {
		p.broken = time.Now()
		p.tickers = p.queue.Add("tickers", p.planTickers, func(ctx context.Context) (func(), error) {
			asked := time.Now()
			all, err := cfg.Client.Tickers(ctx)
			if err != nil {
				return nil, err
			}
			p.mu.Lock()
			if !p.broken.After(asked) { // else once more
				p.broken = time.Time{}
			}
			p.asked = asked
			p.mu.Unlock()
			return func() { h.Tickers(all) }, nil
		})
	}

	l := &poll.List[[]Symbol]{Give: h.Symbols, Clock: p.clock}
	l.Ask = func(ctx context.Context) ([]Symbol, error) {
		all, err := cfg.Client.Symbols(ctx)
		if err == nil && h.Exercises != nil {
			x.expect(all)
		}
		return all, err
	}
	l.Next = func([]Symbol) stamp.Time {
		return poll.First(l.Asked()+stamp.Time(symbolsEvery), l.After(stamp.Time(p.event.Load()), changed...))
	}
	p.symbols = p.queue.Add("symbols", l.Plan, l.Request)
	return p
}

// Close ends it. After it returns, nothing is given out any more. Close the
// client after it.
func (p *Poll) Close() { p.queue.Close() }

// Contract tells that an option has been listed.
func (p *Poll) Contract(*market.Contract) {
	now, ok := p.clock.Now()
	if !ok {
		return // it has not been asked for the first time yet
	}
	p.event.Store(int64(now))
	p.symbols.Wake()
}

// Gap tells that trades are missing. That of one option does not matter here: it
// is known which it is.
func (p *Poll) Gap(g market.Gap) {
	if g.Next != 0 || p.tickers == nil {
		return
	}
	p.mu.Lock()
	p.broken = time.Now()
	p.mu.Unlock()
	p.tickers.Wake()
}

func (p *Poll) planTickers() poll.Plan {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.broken.IsZero() {
		return poll.Plan{At: p.asked.Add(tickersEvery), Urgent: true}
	}
	return poll.Plan{At: p.broken.Add(together), Urgent: true}
}

// exercises is how options have ended.
type exercises struct {
	client Client
	log    *slog.Logger
	give   func([]market.Exercise)
	row    *poll.Row
	turns  poll.Turns
	known  map[string]bool // those in the last reply

	mu      sync.Mutex
	waiting map[stamp.Time]map[string]bool // by the expiry
}

// expect takes note of when which options expire. One that has expired is not
// among all any more, but stays here.
func (x *exercises) expect(all []Symbol) {
	x.mu.Lock()
	for i := range all {
		s := &all[i]
		if s.Pending {
			continue
		}
		if x.waiting[s.Expiry] == nil {
			x.waiting[s.Expiry] = map[string]bool{}
		}
		x.waiting[s.Expiry][s.Symbol] = true
	}
	x.mu.Unlock()
	x.row.Wake()
}

func (x *exercises) plan() poll.Plan {
	if _, ok := x.turns.Clock.Now(); !ok {
		return poll.Plan{}
	}
	if x.turns.Asked() == 0 {
		return poll.Plan{At: time.Now(), Urgent: true}
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	var first stamp.Time
	for expiry := range x.waiting {
		first = poll.First(first, x.turns.After(expiry, ended...))
	}
	return poll.Plan{At: x.turns.At(first), Urgent: true}
}

func (x *exercises) ask(ctx context.Context) (func(), error) {
	begin := x.turns.Begin()
	all, err := x.client.Exercises(ctx, mostExercises)
	if err != nil {
		return nil, err
	}
	x.turns.Done(begin)
	known := make(map[string]bool, len(all))
	var news []market.Exercise
	for _, e := range all {
		if known[e.Symbol] = true; !x.known[e.Symbol] {
			news = append(news, e)
		}
	}
	x.known = known

	x.mu.Lock()
	defer x.mu.Unlock()
	for expiry, symbols := range x.waiting {
		for s := range symbols {
			if known[s] {
				delete(symbols, s)
			}
		}
		if len(symbols) > 0 && x.turns.After(expiry, ended...) != 0 {
			continue
		}
		delete(x.waiting, expiry)
		if len(symbols) > 0 {
			x.log.Warn(journal.Missing, "what", "exercises", "at", expiry.Time(), "count", len(symbols))
		}
	}
	if len(news) == 0 {
		return nil, nil
	}
	return func() { x.give(news) }, nil
}
