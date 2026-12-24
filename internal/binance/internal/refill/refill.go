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

// Package refill gives every trade of a symbol once: those that a stream has
// missed it gets from the exchange by requests.
//
// A trade has a number, one more than the last. So a hole shows with the next
// trade: then a Gap is given out at once, the trades after it go on, and when the
// exchange has answered, a Refill ends the Gap. Of a symbol that is quiet nobody
// would notice a hole for hours; it is checked when the stream was broken, see
// Trades.Gap, and when the exchange tells of a trade that has not come, see
// Trades.Traded.
//
// How far back the exchange answers and in what form differs from market to
// market. That is a Source.
package refill

import (
	"container/heap"
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/poll"
	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

// Now is for Trades.Add.
const Now = -1

const (
	// unknown is the number of the last trade before a symbol has any; it is Now-1.
	unknown = Now - 1

	// settle is how long a trade may be on its way: only when it is over a quiet
	// symbol is checked.
	settle = 10 * time.Second

	// fresh is how late a connection may know that it has brought everything.
	fresh = 2 * time.Second

	firstPause = time.Second // after an error, twice as long every time
	mostPause  = time.Minute

	// The servers of the exchange are not all equally fast: one may not know yet
	// what another has sent. After so many attempts we believe it.
	attempts = 5
)

// Config is what a Trades is made of.
type Config struct {
	Source Source

	// Latest asks for the last trades of all symbols at once, Trade and Symbol of
	// every Ticker. So one request tells which of the quiet ones have something
	// missing. nil: every one is asked for by itself.
	Latest func(ctx context.Context) ([]market.Ticker, error)

	Parallel int          // how many requests go at a time
	Clock    poll.Clock   // of the exchange
	Log      *slog.Logger // nil: slog.Default

	// Unbroken is that of the Feed: whether everything that the exchange has sent
	// of a symbol between two moments has come.
	Unbroken func(symbol string, from, to time.Time) bool

	// What is given out. All that is of one symbol goes one by one.
	Trade  func(t *market.Trade)
	Agg    func(t *market.AggTrade) // nil: there are none
	Refill func(r *market.Refill)
	Gap    func(g market.Gap)
}

// Trades is the trades of many symbols. It is safe for concurrent use.
type Trades struct {
	cfg    Config
	log    *slog.Logger
	lines  sync.Map // *line by symbol
	ctx    context.Context
	cancel context.CancelFunc
	group  sync.WaitGroup

	mu     sync.Mutex
	work   sync.Cond // there is a job, or it is the end
	closed bool
	jobs   jobs
	timers map[*time.Timer]bool // of the jobs that wait
	quiet  []*job               // checks that wait for Latest
	sweep  bool                 // there is a job for them
}

// line is one symbol.
type line struct {
	symbol string

	mu     sync.Mutex // held while something is given out
	weight int64      // the highest goes first
	gone   bool
	base   int64      // as long as upTo is unknown: the last trade before ours; or unknown
	upTo   int64      // all up to this one has been given out, or is in a job; or unknown
	time   stamp.Time // of the last trade that was given out
	since  stamp.Time // as long as upTo is unknown: trades after this moment are ours; 0: not known
	heard  time.Time  // when the stream has last brought a trade
	asked  time.Time  // when the exchange has last told all that it has
	checks int        // how many jobs there have been to look for more; only the last one counts
}

// job is something to ask for.
type job struct {
	line        *line
	after, next int64 // next 0: look whether there is anything after
	weight      int64
	heard       time.Time // the last trade before the hole
	found       time.Time // when the hole was noticed
	pause       time.Duration
	tries       int
	check       int    // line.checks
	begin       bool   // the check with which a symbol begins: nothing is missing yet
	until       int64  // the exchange has told that there are trades up to before this one; 0: it has not
	reply       *Found // what it has told of them, see news
	sweep       bool   // no line: look after Trades.quiet
}

// Open starts without symbols.
func Open(cfg Config) *Trades {
	t := &Trades{cfg: cfg, log: journal.New(cfg.Log), timers: map[*time.Timer]bool{}}
	t.work.L = &t.mu
	t.ctx, t.cancel = context.WithCancel(context.Background())
	for range max(1, cfg.Parallel) {
		t.group.Go(func() {
			for j := t.next(); j != nil; j = t.next() {
				t.do(j)
			}
		})
	}
	return t
}

// Close ends it. After it returns, no Refill comes any more; close the feed
// before it.
func (t *Trades) Close() {
	t.cancel()
	t.mu.Lock()
	t.closed = true
	for timer := range t.timers {
		timer.Stop()
	}
	clear(t.timers)
	t.mu.Unlock()
	t.work.Broadcast()
	t.group.Wait()
}

// Add adds a symbol. from is the first trade that is needed; Now: from now on.
// weight tells which symbols go first, those with the highest.
//
// If the symbol has been there before, what has been given out is remembered, and
// the higher number counts.
func (t *Trades) Add(symbol string, from, weight int64) {
	n := &line{symbol: symbol, upTo: unknown, base: unknown}
	if old, ok := t.lines.LoadOrStore(symbol, n); ok {
		n = old.(*line)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.gone, n.weight = false, weight
	n.heard = time.Time{} // what has come in the meantime was not ours
	n.upTo = max(n.upTo, from-1)
}

// Remove removes a symbol: nothing of it is given out any more.
func (t *Trades) Remove(symbol string) {
	if n := t.line(symbol); n != nil {
		n.mu.Lock()
		defer n.mu.Unlock()
		n.gone = true
	}
}

// Forget removes a symbol for good: what has been given out of it is not
// remembered.
func (t *Trades) Forget(symbol string) {
	t.Remove(symbol)
	t.lines.Delete(symbol)
}

func (t *Trades) line(symbol string) *line {
	n, ok := t.lines.Load(symbol)
	if !ok {
		return nil
	}
	return n.(*line)
}

// Trade takes a trade of the stream.
func (t *Trades) Trade(e *market.Trade) {
	n := t.line(e.Symbol)
	if n == nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if t.pass(n, e.ID, e.ID, e.Time) {
		t.cfg.Trade(e)
	}
}

// AggTrade takes a trade of the stream that is there in case the other one
// fails. One of which a part has come already by itself is left out: the rest
// comes by itself, too, or in a Refill.
func (t *Trades) AggTrade(e *market.AggTrade) {
	n := t.line(e.Symbol)
	if n == nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	switch {
	case n.upTo == unknown || e.First > n.upTo:
		if t.pass(n, e.First, e.Last, e.Time) {
			t.cfg.Agg(e)
		}
	case e.Last > n.upTo && !n.gone:
		t.look(n)
	}
}

// pass reports whether trades are new. n.mu is held.
func (t *Trades) pass(n *line, first, last int64, at stamp.Time) bool {
	if n.gone || n.upTo != unknown && last <= n.upTo {
		return false
	}
	if n.upTo == unknown && n.base != unknown && first > n.base+1 {
		n.upTo = n.base
	}
	if n.upTo != unknown && first > n.upTo+1 {
		t.hole(n, first)
	}
	n.upTo, n.time, n.heard = last, max(n.time, at), time.Now()
	return true
}

// hole tells of a hole after the last trade and has it filled. n.mu is held.
func (t *Trades) hole(n *line, next int64) {
	t.cfg.Gap(market.Gap{Symbol: n.symbol, After: n.upTo, Next: next})
	now := time.Now()
	t.push(&job{line: n, after: n.upTo, next: next, weight: n.weight, heard: n.heard, found: now})
}

// Gap takes a Gap of the stream. That there is a hole the numbers tell, too, so
// only two kinds matter: with Next 0 the stream was broken, and there may be
// trades that nobody knows of; and with a Next that is not above After the
// exchange has started to count anew.
func (t *Trades) Gap(g market.Gap) {
	n := t.line(g.Symbol)
	if n == nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	switch {
	case n.gone:
	case g.Next == 0:
		t.look(n)
	case g.Next <= g.After:
		n.upTo, n.base = unknown, unknown
		t.cfg.Gap(g)
	}
}

// Look has a symbol checked for trades after the last one, as after a Gap with
// Next 0.
func (t *Trades) Look(symbol string) { t.Gap(market.Gap{Symbol: symbol}) }

// Begun tells that the stream brings the trades of a symbol from now on, if one
// stream is for many: Gap does the same for streams of one symbol.
func (t *Trades) Begun(symbol string) {
	n := t.line(symbol)
	if n == nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.since == 0 {
		n.since, _ = t.cfg.Clock.Now()
	}
}

// Missing reports whether a trade that the exchange tells of has not come.
func (t *Trades) Missing(e *market.Trade) bool {
	n := t.line(e.Symbol)
	if n == nil {
		return false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.upTo == unknown {
		return n.since != 0 && e.Time > n.since
	}
	return e.ID > n.upTo
}

// Traded tells when a symbol has last traded, by the time of the exchange. If
// that trade has not come, and does not in the next 10 seconds, it is asked for.
func (t *Trades) Traded(symbol string, last stamp.Time) {
	n := t.line(symbol)
	if n == nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.gone || last <= n.time || n.upTo == unknown && (n.since == 0 || last <= n.since) {
		return
	}
	t.look(n)
}

// look has a symbol checked for trades after the last one. n.mu is held.
func (t *Trades) look(n *line) {
	begin := n.upTo == unknown && n.since == 0 // nothing is missing yet
	if begin {
		if n.since, _ = t.cfg.Clock.Now(); n.since == 0 || t.cfg.Latest == nil {
			return
		}
	}
	n.checks++
	j := &job{line: n, after: n.upTo, weight: n.weight, heard: n.heard, found: time.Now(), check: n.checks, begin: begin}
	if t.cfg.Latest == nil {
		t.later(j, settle)
		return
	}
	t.mu.Lock()
	t.quiet = append(t.quiet, j)
	first := !t.sweep
	t.sweep = true
	t.mu.Unlock()
	if first {
		t.later(&job{sweep: true}, settle)
	}
}

// latest finds out for which of the quiet symbols there are trades that have not
// come.
func (t *Trades) latest(j *job) {
	begin := time.Now()
	l, err := t.cfg.Latest(t.ctx)
	if t.ctx.Err() != nil {
		return
	}
	if err != nil && !poll.Refused(err) {
		t.again(j)
		return
	}
	if err != nil {
		l = nil // then each is asked for by itself
	}
	ids := make(map[string]int64, len(l))
	for i := range l {
		ids[l[i].Symbol] = l[i].Trade
	}
	t.mu.Lock()
	k := 0
	for k < len(t.quiet) && begin.Sub(t.quiet[k].found) >= settle {
		k++
	}
	ready := t.quiet[:k]
	t.quiet = t.quiet[k:]
	t.sweep = len(t.quiet) > 0
	wait := time.Duration(0)
	if t.sweep {
		wait = settle - time.Since(t.quiet[0].found)
	}
	t.mu.Unlock()
	if wait > 0 || t.sweep {
		t.later(&job{sweep: true}, wait)
	}
	for _, j := range ready {
		if id, ok := ids[j.line.symbol]; !t.compare(j, id, ok) {
			t.push(j)
		}
	}
}

// day is how far back Latest looks.
const day = 24 * time.Hour

// compare compares the last trade of a symbol with what has come. It returns
// false if the symbol has to be asked for by itself: something is missing, or
// that is not certain. Nothing is given out yet, since what seems to be missing
// may be on its way.
func (t *Trades) compare(j *job, id int64, known bool) bool {
	n := j.line
	n.mu.Lock()
	defer n.mu.Unlock()
	switch {
	case !j.valid():
		return true
	case !known:
		return false
	case id < 0: // no trade for a day
		return n.upTo == unknown || time.Since(n.heard) < day || time.Since(n.asked) < day
	case n.upTo == unknown && n.base == unknown:
		if j.begin {
			n.base = id
		}
		return j.begin // else some of them may be from after the beginning
	case n.upTo == unknown:
		j.after = n.base
	}
	if id <= j.after {
		return true
	}
	j.until = id + 1
	return false
}

func (t *Trades) push(j *job) {
	t.mu.Lock()
	heap.Push(&t.jobs, j)
	t.mu.Unlock()
	t.work.Signal()
}

func (t *Trades) later(j *job, d time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return
	}
	var timer *time.Timer
	timer = time.AfterFunc(d, func() {
		t.mu.Lock()
		delete(t.timers, timer)
		t.mu.Unlock()
		t.push(j)
	})
	t.timers[timer] = true
}

// next waits for a job and takes the most important one; nil: it is the end.
func (t *Trades) next() *job {
	t.mu.Lock()
	defer t.mu.Unlock()
	for len(t.jobs) == 0 && !t.closed {
		t.work.Wait()
	}
	if t.closed {
		return nil
	}
	return heap.Pop(&t.jobs).(*job)
}

// do does a job, or puts it back for later.
func (t *Trades) do(j *job) {
	if j.sweep {
		t.latest(j)
		return
	}
	n := j.line
	if j.next == 0 && !t.still(j) {
		return
	}
	if j.reply != nil {
		t.more(j, *j.reply)
		return
	}
	f, err := t.cfg.Source(t.ctx, n.symbol, j.after, max(j.next, j.until))
	if t.ctx.Err() != nil {
		return
	}
	if err != nil {
		if !poll.Refused(err) {
			t.again(j)
			return
		}
		// The symbol has gone, or we cannot read the reply: it will not get better.
		f = Found{Lost: true}
	}
	if j.tries++; f.Behind && j.tries < attempts {
		t.again(j)
		return
	}
	if j.next == 0 {
		if err != nil {
			f.Lost = false // nothing is known to be lost
		} else {
			t.answered(n, &f)
		}
		if last, _ := f.last(); err == nil && (last > j.after || j.until > 0) {
			// The stream may be about to bring them. If it does, it is the one to
			// tell, because it has trades that requests leave out.
			j.reply = &f
			t.later(j, fresh)
		}
		return
	}
	rest := *j
	r := &market.Refill{Symbol: n.symbol, After: j.after, Next: j.next, Trades: f.Trades, Agg: f.Agg, Lost: f.Lost, Unsent: t.unsent(j)}
	if last, _ := f.last(); f.More && last > j.after {
		r.Next = last + 1
		rest.after, rest.pause, rest.tries = last, 0, 0
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	t.give(n, r)
	if rest.after != j.after && !n.gone {
		t.push(&rest)
	}
}

func (t *Trades) again(j *job) {
	j.pause = min(max(2*j.pause, firstPause), mostPause)
	t.later(j, j.pause)
}

// give gives out a Refill. n.mu is held.
func (t *Trades) give(n *line, r *market.Refill) {
	if n.gone || t.ctx.Err() != nil {
		return
	}
	t.log.Info(journal.Refilled, "symbol", n.symbol, "after", r.After, "next", r.Next, "trades", len(r.Trades), "agg", len(r.Agg), "lost", r.Lost, "unsent", r.Unsent)
	t.cfg.Refill(r)
}

// still reports whether a check is needed: if trades have come since, the numbers
// have told whether there is a hole.
func (t *Trades) still(j *job) bool {
	n := j.line
	n.mu.Lock()
	defer n.mu.Unlock()
	return j.valid()
}

// valid reports whether nothing has happened since a check was begun. Its line.mu
// is held.
func (j *job) valid() bool {
	n := j.line
	return !n.gone && (n.upTo == j.after || n.upTo == unknown && n.base == j.after) && n.checks == j.check
}

// answered notes when the exchange has told all that it has of a symbol.
func (t *Trades) answered(n *line, f *Found) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !f.More {
		n.asked = time.Now()
	}
}

// more gives out trades after the last one that the stream has not brought.
func (t *Trades) more(j *job, f Found) {
	n := j.line
	unsent := t.unsent(j)
	n.mu.Lock()
	defer n.mu.Unlock()
	if !j.valid() {
		return
	}
	after := j.after
	if after == unknown {
		i := 0
		for i < len(f.Trades) && f.Trades[i].Time <= n.since {
			i++
		}
		f.Lost = f.Lost && i == 0
		f.Trades, f.Agg = f.Trades[i:], nil // with Agg it would not be the last trades
		if len(f.Trades) > 0 {
			after = f.Trades[0].ID - 1
		}
	}
	last, at := f.last()
	if j.until > 0 && !f.More {
		last = max(last, j.until-1)
	}
	if last <= after {
		return
	}
	n.upTo, n.time = last, max(n.time, at)
	t.cfg.Gap(market.Gap{Symbol: n.symbol, After: after, Next: last + 1})
	t.give(n, &market.Refill{Symbol: n.symbol, After: after, Next: last + 1, Trades: f.Trades, Agg: f.Agg, Lost: f.Lost, Unsent: unsent})
	if f.More {
		n.checks++
		t.push(&job{line: n, after: last, weight: n.weight, heard: j.heard, found: j.found, check: n.checks, until: j.until})
	}
}

// unsent reports whether the stream has worked all the time. That it has just
// now shows only a second later; that it has not mostly at once.
func (t *Trades) unsent(j *job) bool {
	if t.cfg.Unbroken == nil || j.heard.IsZero() {
		return false
	}
	if !t.cfg.Unbroken(j.line.symbol, j.heard, j.found.Add(-fresh)) {
		return false
	}
	for !t.cfg.Unbroken(j.line.symbol, j.heard, j.found) {
		if time.Since(j.found) > 2*fresh {
			return false
		}
		select {
		case <-time.After(fresh / 8):
		case <-t.ctx.Done():
			return false
		}
	}
	return true
}

// jobs is a heap: that for all quiet symbols first, holes before checks, and then
// by weight.
type jobs []*job

func (h jobs) Len() int { return len(h) }
func (h jobs) Less(i, k int) bool {
	if a, b := h[i].sweep, h[k].sweep; a != b {
		return a
	}
	if a, b := h[i].next != 0, h[k].next != 0; a != b {
		return a
	}
	return h[i].weight > h[k].weight
}
func (h jobs) Swap(i, k int) { h[i], h[k] = h[k], h[i] }
func (h *jobs) Push(j any)   { *h = append(*h, j.(*job)) }
func (h *jobs) Pop() any {
	last := len(*h) - 1
	j := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return j
}
