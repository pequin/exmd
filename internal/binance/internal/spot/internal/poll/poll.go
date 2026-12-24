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

// Package poll asks REST again and again which pairs there are on Spot. The
// streams bring all the rest, but there is none that tells of a new pair.
package poll

import (
	"context"
	"log/slog"
	"sync"
	"time"

	queue "github.com/pequin/exmd/internal/binance/internal/poll"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/fetch"
	"github.com/pequin/exmd/internal/binance/internal/spot/internal/limiter"
	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

// Client is a *fetch.Client.
type Client interface {
	Symbols(ctx context.Context) ([]fetch.Symbol, error)
}

var _ Client = (*fetch.Client)(nil)

// Config is what a Poll is made of.
type Config struct {
	Set    *pool.Set    // of package limiter, the one that the client has
	Client Client       // a *fetch.Client
	Log    *slog.Logger // nil: slog.Default
}

const every = 5 * time.Minute

// listed is when to ask after a pair has been seen that is not known: REST may be
// behind the stream.
var listed = []time.Duration{0, 10 * time.Second, 20 * time.Second, 40 * time.Second}

// Poll asks. It is safe for concurrent use.
type Poll struct {
	clock queue.Clock
	queue *queue.Queue
	row   *queue.Row

	mu    sync.Mutex
	known map[string]bool // the pairs of the last reply, and those that REST does not know, until it is asked in its turn; nil: none has come
	seen  map[string]bool // that are in neither
	at    stamp.Time      // when the last of them was seen for the first time
}

// Open starts to ask. symbols takes all pairs that are traded whenever something
// about them has changed; the first time maybe before Open returns. Do not change
// what is given.
func Open(cfg Config, symbols func([]fetch.Symbol)) *Poll {
	call := pool.Call{Host: limiter.REST, Name: "exchangeInfo"}
	p := &Poll{clock: queue.Clock{Set: cfg.Set, Call: call}, seen: map[string]bool{}}
	p.queue = queue.Open(queue.Config{Set: cfg.Set, Call: call, Log: journal.New(cfg.Log).With(journal.Venue, "spot")})

	l := &queue.List[[]fetch.Symbol]{Give: symbols, Clock: p.clock}
	var planned stamp.Time // the last request that was not because of a pair
	l.Next = func([]fetch.Symbol) stamp.Time {
		p.mu.Lock()
		defer p.mu.Unlock()
		return queue.First(planned+stamp.Time(every), l.After(p.at, listed...))
	}
	l.Ask = func(ctx context.Context) ([]fetch.Symbol, error) {
		begin := l.Begin()
		all, err := cfg.Client.Symbols(ctx)
		if err != nil {
			return nil, err
		}
		if begin == 0 {
			begin = l.Begin()
		}
		if begin >= planned+stamp.Time(every) {
			planned = begin
		}
		p.learn(all, begin, planned == begin)
		return all, nil
	}
	p.row = p.queue.Add("symbols", l.Plan, l.Request)
	return p
}

// learn takes the pairs of a reply. turn: it was asked for because it was time,
// and those that REST has not known until now may cause requests again.
func (p *Poll) learn(all []fetch.Symbol, begin stamp.Time, turn bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	known := make(map[string]bool, len(all))
	for i := range all {
		known[all[i].Symbol] = true
	}
	if last := p.at + stamp.Time(listed[len(listed)-1]); p.at != 0 && begin >= last {
		p.at = 0
		if !turn {
			for s := range p.seen {
				known[s] = true
			}
		}
		clear(p.seen)
	}
	if !turn {
		for s := range p.known { // those not known to REST, and harmless otherwise
			known[s] = true
		}
	}
	p.known = known
	for s := range p.seen {
		if known[s] {
			delete(p.seen, s)
		}
	}
	if len(p.seen) == 0 {
		p.at = 0
	}
}

// Close ends it. After it returns, nothing is given out any more. Close the
// client after it.
func (p *Poll) Close() { p.queue.Close() }

// Tickers tells which pairs there are on the stream. A new one is a reason to
// ask.
func (p *Poll) Tickers(t *market.Tickers) {
	news := false
	p.mu.Lock()
	if p.known != nil {
		for i := range t.List {
			if s := t.List[i].Symbol; !p.known[s] && !p.seen[s] {
				p.seen[s], news = true, true
			}
		}
		if news {
			p.at, _ = p.clock.Now()
		}
	}
	p.mu.Unlock()
	if news {
		p.row.Wake()
	}
}
