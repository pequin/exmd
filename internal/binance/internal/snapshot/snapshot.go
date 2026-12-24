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

// Package snapshot asks for the order books that the changes of a stream go on
// from, when one is needed: at the beginning, after a hole in the changes, when
// the price comes near to where the last one ended, and every few hours.
//
// It keeps no order books. The changes are given out as they come and never wait
// for anything. With a snapshot go those changes that have been given out already
// and are not in it: so whoever keeps a book takes the snapshot, applies them, and
// goes on with the changes to come.
//
// An exchange does not tell of levels that were not in the snapshot and have not
// changed since. That is why one is not enough: when the price gets there, the
// book has holes.
package snapshot

import (
	"context"
	"log"
	"log/slog"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/poll"
	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

const (
	unknown = -1 // number of a change
	empty   = -1 // Prev of the first change of a book: it was empty

	age   = 4 * time.Hour   // when a snapshot is taken anew though nothing has happened
	again = 2 * time.Second // after one that did not fit
	quick = 3               // after so many in a row, twice as long every time
	most  = time.Minute     // but no longer

	// blanks is how many times the exchange has to say that a book is empty and has
	// no number, though there have been changes, until we believe it.
	blanks = 3
)

// reason is why a snapshot is needed, the most important first.
type reason int

const (
	none    reason = iota
	hole           // changes are missing
	begin          // there has been no snapshot yet
	deeper         // the last one did not reach the end of the book
	reached        // the price has gone half of the way to its edge
	old
)

// Config is what a Books is made of.
type Config struct {
	Queue  *poll.Queue // of the pool that Ask draws from; close it before the feed
	Ask    func(ctx context.Context, symbol string, levels int) (*market.Book, error)
	Levels []int         // how many to ask for; the next number if a side has as many as were asked for
	Blank  bool          // the exchange loses books that nobody trades, and tells then that they are empty and have no number
	Lead   time.Duration // by how much a snapshot may be older than the moment of the request
	Log    *slog.Logger  // nil: slog.Default

	// What is given out. All that is of one symbol goes one by one.
	Diff func(d *market.Diff)
	Book func(b *market.Book, since []market.Diff)
	Gap  func(g market.Gap)
}

// Books is the snapshots of many symbols. It is safe for concurrent use.
type Books struct {
	cfg   Config
	log   *slog.Logger
	books sync.Map // *book by symbol
}

// book is one symbol.
type book struct {
	symbol string
	of     *Books
	row    atomic.Pointer[poll.Row]
	edges  atomic.Pointer[edges] // of the last snapshot; nil: the price has gone too far already

	mu     sync.Mutex // held while something is given out
	gone   bool
	back   bool  // it was there before: what is known of its book is of the past
	told   bool  // a Gap has said that something may be missing, and nothing has come since
	alive  bool  // the changes come
	wait   bool  // no snapshot is needed until the first change, or Ready
	whole  bool  // there has been a snapshot
	upTo   int64 // the last change that was given out, by itself or in a snapshot; or unknown
	given  int64 // and by itself
	level  int   // of Config.Levels
	keep   bool  // a request is on its way: keep the changes
	since  []market.Diff
	missed bool // the stream was broken meanwhile, so the snapshot is of no use
	odd    int  // how many snapshots in a row did not fit
	blank  int  // and how many of them were empty and without a number

	plan struct { // its lock is never held for long
		sync.Mutex
		why    reason
		at     time.Time
		weight int64
	}
}

// edges is where the price is half of the way from the best price of a snapshot to
// the last one that it has. If a side was complete, it has none.
type edges struct{ low, high float64 }

// Open starts without symbols.
func Open(cfg Config) *Books {
	if len(cfg.Levels) == 0 {
		log.Fatal("snapshot: no Levels")
	}
	return &Books{cfg: cfg, log: journal.New(cfg.Log)}
}

// Add adds a symbol; its stream must be added after it. weight tells which go
// first at the beginning, those with the highest. wait: the symbol is not traded
// yet, so its book will begin empty, and no snapshot is needed; see Ready.
//
// If the symbol has been there before, a Gap tells first that its old book is
// worth nothing any more.
func (s *Books) Add(symbol string, weight int64, wait bool) {
	n := &book{symbol: symbol, of: s, upTo: unknown, given: unknown}
	if old, ok := s.books.LoadOrStore(symbol, n); ok {
		n = old.(*book)
	}
	n.mu.Lock()
	n.back = n.upTo != unknown
	n.gone, n.told, n.alive, n.wait, n.whole, n.level, n.keep, n.since, n.odd, n.blank = false, false, false, wait, false, 0, false, nil, 0, 0
	n.edges.Store(nil)
	n.plan.Lock()
	n.plan.why, n.plan.weight = none, weight
	n.plan.Unlock()
	n.mu.Unlock()
	if r := n.row.Swap(s.cfg.Queue.Add(symbol, n.next, n.ask)); r != nil {
		r.Remove()
	}
}

// Remove removes a symbol: nothing of it is given out any more.
func (s *Books) Remove(symbol string) {
	n := s.book(symbol)
	if n == nil {
		return
	}
	if r := n.row.Load(); r != nil {
		r.Remove()
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.gone, n.since = true, nil
	n.edges.Store(nil)
}

func (s *Books) book(symbol string) *book {
	n, ok := s.books.Load(symbol)
	if !ok {
		return nil
	}
	return n.(*book)
}

// Ready tells that a symbol is traded now that was not when it was added. If its
// book has not begun by itself, a snapshot is needed.
func (s *Books) Ready(symbol string) {
	if n := s.book(symbol); n != nil {
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.wait {
			n.wait = false
			n.begin()
		}
	}
}

// Diff takes a change from the stream. If two streams bring the same changes in
// steps of their own, what is not newer than the last one is left out: it would
// put old sizes in the place of new ones.
func (s *Books) Diff(d *market.Diff) {
	n := s.book(d.Symbol)
	if n == nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.gone {
		return
	}
	n.renew()
	if d.Prev == empty {
		n.given = unknown
	}
	if n.given != unknown && d.Last <= n.given {
		return
	}
	switch {
	case d.Prev == empty:
		n.wait, n.whole, n.since, n.upTo = false, true, nil, unknown
		n.edges.Store(nil)
		n.need(old, time.Now().Add(age), true)
		s.cfg.Book(&market.Book{Symbol: d.Symbol}, nil)
	case n.upTo != unknown && !follows(d, n.upTo):
		if !n.told {
			s.cfg.Gap(market.Gap{Symbol: d.Symbol, After: n.upTo, Next: d.First})
		}
		n.since = nil // a snapshot may still go together with what comes now
		n.need(hole, time.Now(), false)
	}
	if n.keep {
		c := *d
		c.Bids, c.Asks = slices.Clone(d.Bids), slices.Clone(d.Asks)
		n.since = append(n.since, c)
	}
	s.cfg.Diff(d)
	n.upTo, n.given, n.told = max(n.upTo, d.Last), d.Last, false
	if !n.alive || n.wait {
		n.alive, n.wait = true, false
		n.begin()
	}
}

// follows reports whether nothing is missing between a change and that with the
// number last.
func follows(d *market.Diff, last int64) bool {
	if d.Prev != 0 {
		return d.Prev <= last
	}
	return d.First <= last+1
}

// Gap takes a Gap of the stream. That there is a hole between two changes they
// tell themselves, so only two kinds matter: with Next 0 the stream has begun, or
// was broken and works again; and with a Next that is not above After the exchange
// has started to count anew.
func (s *Books) Gap(g market.Gap) {
	n := s.book(g.Symbol)
	if n == nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.gone {
		return
	}
	n.renew()
	switch {
	case g.Next == 0:
		n.alive = true
		if n.upTo == unknown {
			n.begin()
			return
		}
		g.After = n.upTo
	case g.Next <= g.After:
		n.upTo, n.given = unknown, unknown
	default:
		return
	}
	s.cfg.Gap(g)
	n.since, n.missed, n.told = nil, true, n.upTo != unknown
	n.need(hole, time.Now(), false)
}

// renew forgets the past of a symbol that is back, now that its stream is there,
// too. n.mu is held.
func (n *book) renew() {
	if n.back {
		n.of.cfg.Gap(market.Gap{Symbol: n.symbol, After: n.upTo})
		n.back, n.upTo, n.given = false, unknown, unknown
	}
}

// Missing reports whether a change that the exchange tells of has not come.
func (s *Books) Missing(symbol string, last int64) bool {
	n := s.book(symbol)
	if n == nil {
		return false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.upTo != unknown && last > n.upTo
}

// Forget removes a symbol for good.
func (s *Books) Forget(symbol string) {
	s.Remove(symbol)
	s.books.Delete(symbol)
}

// begin has the first snapshot taken if it is time to. n.mu is held.
func (n *book) begin() {
	if n.alive && !n.wait && !n.whole {
		n.need(begin, time.Now(), false)
	}
}

// Trade tells of a trade, and so of the price. It is quick.
func (s *Books) Trade(t *market.Trade) {
	if t.Kind != market.Regular && t.Kind != market.Retail { // others may be at any price
		return
	}
	n := s.book(t.Symbol)
	if n == nil {
		return
	}
	e := n.edges.Load()
	if e == nil {
		return
	}
	if p := t.Price.Float64(); p >= e.low && p <= e.high || !n.edges.CompareAndSwap(e, nil) {
		return
	}
	n.need(reached, time.Now(), false)
}

// need tells that a snapshot is needed. If one is for a more important reason,
// that stays, unless anyway.
func (n *book) need(why reason, at time.Time, anyway bool) {
	n.plan.Lock()
	news := anyway || n.plan.why == none || why < n.plan.why
	if news {
		n.plan.why, n.plan.at = why, at
	}
	n.plan.Unlock()
	if r := n.row.Load(); r != nil && news {
		r.Wake()
	}
}

// next is the plan of the row.
func (n *book) next() poll.Plan {
	n.plan.Lock()
	defer n.plan.Unlock()
	if n.plan.why == none {
		return poll.Plan{}
	}
	return poll.Plan{
		At: n.plan.at, Since: rank(n.plan.why, n.plan.at), Weight: n.plan.weight,
		Hurry: n.plan.why == hole || n.plan.why == begin, // without a book the changes are worth nothing
	}
}

// rank puts the reasons one after another: every one of them has a part of the
// time for itself. Within one the earliest goes first. But when all come together,
// at the beginning or because all connections have broken, that is left to the
// weight.
func rank(why reason, at time.Time) stamp.Time {
	const era = 1 << 61 // 73 years, and we are in the first
	switch why {
	case hole:
		return stamp.Time(at.Truncate(time.Minute).UnixNano()) - 2*era
	case begin:
		return -era / 2
	case deeper:
		return 0
	case reached:
		return stamp.Time(at.UnixNano())
	default:
		return stamp.Time(at.UnixNano()) + era
	}
}

// ask makes the request. After an error the queue makes the row wait.
func (n *book) ask(ctx context.Context) (give func(), err error) {
	n.plan.Lock()
	hurry := n.plan.why == hole || n.plan.why == begin // first a book at all, then all of it
	n.plan.Unlock()
	n.mu.Lock()
	n.keep, n.since, n.missed = true, nil, false
	level := n.level
	if hurry {
		level = 0
	}
	n.mu.Unlock()
	defer func() {
		if err != nil {
			n.mu.Lock()
			n.keep, n.since = false, nil
			n.mu.Unlock()
		}
	}()
	if n.of.cfg.Lead > 0 {
		select {
		case <-time.After(n.of.cfg.Lead):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	b, err := n.of.cfg.Ask(ctx, n.symbol, n.of.cfg.Levels[level])
	if err != nil {
		return nil, err
	}
	return func() { n.give(b, level) }, nil
}

// give gives out a snapshot.
func (n *book) give(b *market.Book, level int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	since := n.since
	n.keep, n.since = false, nil
	if n.gone || n.missed {
		return // the reason is there still, so the queue asks again
	}
	// Options that nobody trades lose their book at the exchange now and then:
	// it is empty, and its number is 0.
	if n.of.cfg.Blank && n.upTo > 0 && b.Last == 0 && len(b.Bids)+len(b.Asks) == 0 && len(since) == 0 {
		if n.blank++; n.blank >= blanks {
			b.Last = n.upTo
		}
	} else {
		n.blank = 0
	}
	for len(since) > 0 && since[0].Last <= b.Last {
		since = since[1:]
	}
	// Is there a hole between the snapshot and the changes after it? If there have
	// been none since the request, it must be no older than the last one before.
	if len(since) > 0 && !follows(&since[0], b.Last) || len(since) == 0 && n.upTo > b.Last {
		n.of.log.Warn(journal.Outdated, "symbol", n.symbol, "last", b.Last, "known", n.upTo, "since", len(since))
		n.need(hole, time.Now().Add(min(again<<min(max(0, n.odd-quick), 10), most)), true)
		n.odd++
		return
	}
	n.odd, n.blank, n.told = 0, 0, false
	n.whole, n.wait, n.upTo = true, false, max(n.upTo, b.Last)

	levels := n.of.cfg.Levels[level]
	e := &edges{math.Inf(-1), math.Inf(1)}
	if len(b.Bids) >= levels {
		e.low = middle(b.Bids)
	}
	if len(b.Asks) >= levels {
		e.high = middle(b.Asks)
	}
	n.edges.Store(e)
	longest := max(len(b.Bids), len(b.Asks))
	switch {
	case longest >= levels && level+1 < len(n.of.cfg.Levels):
		n.level = level + 1
		n.need(deeper, time.Now(), true)
	default:
		n.level = level
		if level > 0 && longest < n.of.cfg.Levels[level-1] {
			n.level--
		}
		n.need(old, time.Now().Add(age), true)
	}
	n.of.cfg.Book(b, since)
}

func middle(l []market.Level) float64 {
	return (l[0].Price.Float64() + l[len(l)-1].Price.Float64()) / 2
}
