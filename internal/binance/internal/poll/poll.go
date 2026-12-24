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

// Package poll decides which request to make next, for data that has to be asked
// for again and again.
//
// A Queue is for one pool of limits. It has rows: a row is one thing to ask for,
// such as the open interest of one contract. A row waits until it is time, and
// of those whose time has come the one goes first whose data is out of date the
// longest. So with few rows each is asked for as often as it makes sense, and
// with many the limit is used in full and nobody is forgotten.
//
// What "time" and "out of date" mean, the owner of a row tells with a Plan. The
// queue keeps no opinion of its own: it asks for the Plan anew after every
// reply, when the time in it has come, and whenever Wake is called.
//
// The rows give way to those who ask the pool themselves, such as for the
// beginning of an order book, and leave them a part of the limit.
package poll

import (
	"container/heap"
	"context"
	"errors"
	"log"
	"log/slog"
	"sync"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/stamp"
)

const (
	// share is the part of a limit that the rows use unless the owner tells
	// another one. The rest is for the others, and for what has to be asked
	// twice.
	share = 0.85

	// After no reply a row waits this long, twice as long every time.
	firstPause = 2 * time.Second
	mostPause  = time.Minute

	// refusedPause is how long it waits after the exchange has refused it, or
	// has sent what we cannot read. That does not pass soon.
	refusedPause = 5 * time.Minute

	closedPause = time.Second // the limits are not known yet

	summary = time.Hour
)

// Config is what a Queue is made of.
type Config struct {
	Set  *pool.Set
	Call pool.Call // one that draws from the pool, whatever the rows ask for
	Even bool      // spread the requests over the whole of the window

	// Share is the part of the limit up to which the rows go; 0: 0.85. What
	// others have used counts, too. Two queues of one pool take turns whatever
	// their requests cost, so the one with the heavier ones needs a lower share. As
	// long as a row that goes next is in a hurry, it is 0.85 at least.
	Share float64

	Log *slog.Logger // nil: slog.Default
}

// Plan is when to ask for a row.
type Plan struct {
	At     time.Time  // not before; zero: not until Wake
	Since  stamp.Time // when its data went out of date; of those whose time has come, the earliest goes first
	Weight int64      // and if that is the same, the highest

	// Urgent: a row that is asked for so rarely that it is never compared with
	// the others. It goes at its time and does not give way to anybody.
	Urgent bool

	// Hurry: data is being lost for want of this row, so it does not leave a part
	// of the limit to another queue, see Config.Share.
	Hurry bool
}

// Ask makes the request of a row. give, unless it is nil, gives out what has
// come; it is not called if the row has been removed in the meantime. There may
// be both, if a part of it has come.
//
// After an error the row waits for some time, whatever its Plan says. Errors are
// not written to the log: those who make requests do that.
type Ask func(ctx context.Context) (give func(), err error)

// Queue is the rows of one pool. It is safe for concurrent use.
type Queue struct {
	cfg    Config
	log    *slog.Logger
	name   string // of the pool
	ctx    context.Context
	cancel context.CancelFunc
	work   chan struct{} // a row may be ready
	look   chan struct{} // the first row to wake up may be another
	group  sync.WaitGroup

	mu     sync.Mutex
	closed bool
	rows   int
	asleep sleepers
	ready  ready
	asked  int // since the last summary, as those below
	failed int
	late   time.Duration // the longest that a row was ready before it went
}

// Row is one thing to ask for.
type Row struct {
	queue *Queue
	name  string
	plan  func() Plan
	ask   Ask

	// Under the lock of the queue.
	state   state
	stale   bool // the Plan has to be asked for again
	removed bool
	next    Plan
	index   int       // in the heap that it is in
	hold    time.Time // after an error
	pause   time.Duration
}

type state int

const (
	idle     state = iota // until Wake
	planning              // somebody asks for its Plan, or its request is on its way and he will afterwards
	asleep                // until next.At
	waiting               // for its turn
)

// Open starts a queue without rows.
func Open(cfg Config) *Queue {
	if cfg.Share == 0 {
		cfg.Share = share
	}
	if !(cfg.Share > 0 && cfg.Share <= 1) {
		log.Fatalf("poll: a share of %v", cfg.Share)
	}
	name, parallel := cfg.Set.Parallel(cfg.Call)
	q := &Queue{
		cfg: cfg, name: name, log: journal.New(cfg.Log).With(journal.Pool, name),
		work: make(chan struct{}, parallel), look: make(chan struct{}, 1),
	}
	q.ctx, q.cancel = context.WithCancel(context.Background())
	q.group.Go(q.wake)
	for range parallel {
		q.group.Go(q.serve)
	}
	return q
}

// Close stops the queue and breaks off the requests on their way. After it
// returns, nothing is given out any more. No function of a row must call it.
func (q *Queue) Close() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
	q.cancel()
	q.group.Wait()
}

// Add adds a row and asks for its plan at once. The functions of one row are
// never called at the same time, and never by Remove. plan must be quick; it and
// give may use the queue, but must not close it.
func (q *Queue) Add(name string, plan func() Plan, ask Ask) *Row {
	r := &Row{queue: q, name: name, plan: plan, ask: ask}
	q.mu.Lock()
	q.rows++
	q.mu.Unlock()
	r.Wake()
	return r
}

// Wake tells that the plan has changed. If the request of the row is on its way,
// the plan is asked for after it, as always, so nothing gets lost. It must not be
// called with a lock that plan takes, too.
func (r *Row) Wake() {
	q := r.queue
	q.mu.Lock()
	if r.removed || q.closed {
		q.mu.Unlock()
		return
	}
	r.stale = true
	if r.state == planning {
		q.mu.Unlock()
		return
	}
	q.take(r)
	q.mu.Unlock()
	q.place(r)
}

// Remove removes the row. If its request is on its way, the reply is not given
// out any more; only if that has begun already, it goes on.
func (r *Row) Remove() {
	q := r.queue
	q.mu.Lock()
	defer q.mu.Unlock()
	if r.removed {
		return
	}
	r.removed = true
	q.rows--
	if r.state != planning {
		q.take(r)
		r.state = idle
	}
}

// take takes a row out of the heap that it is in, for the caller to plan it.
// q.mu is held.
func (q *Queue) take(r *Row) {
	switch r.state {
	case asleep:
		heap.Remove(&q.asleep, r.index)
	case waiting:
		heap.Remove(&q.ready, r.index)
	}
	r.state = planning
}

// place asks for the plan of a row and puts it where it belongs. The row is in
// the hands of the caller: its state is planning.
func (q *Queue) place(r *Row) {
	for {
		q.mu.Lock()
		if r.removed || q.closed {
			r.state = idle
			q.mu.Unlock()
			return
		}
		r.stale = false
		q.mu.Unlock()

		p := r.plan()

		q.mu.Lock()
		if r.stale && !r.removed {
			q.mu.Unlock()
			continue
		}
		q.put(r, p)
		q.mu.Unlock()
		return
	}
}

// put puts a row where its plan says. q.mu is held.
func (q *Queue) put(r *Row, p Plan) {
	r.next, r.state = p, idle
	if r.removed || q.closed || p.At.IsZero() {
		return
	}
	if r.next.At.Before(r.hold) {
		r.next.At = r.hold
	}
	if !p.Urgent && !r.next.At.After(time.Now()) {
		r.state = waiting
		heap.Push(&q.ready, r)
		signal(q.work)
		return
	}
	r.state = asleep
	heap.Push(&q.asleep, r)
	if r.index == 0 {
		signal(q.look)
	}
}

func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// wake looks after the rows whose time comes.
func (q *Queue) wake() {
	timer := time.NewTimer(0)
	defer timer.Stop()
	told := time.Now()
	for {
		select {
		case <-timer.C:
		case <-q.look:
		case <-q.ctx.Done():
			return
		}
		next := told.Add(summary)
		if now := time.Now(); !now.Before(next) {
			q.tell()
			told, next = now, now.Add(summary)
		}
		for {
			q.mu.Lock()
			if len(q.asleep) == 0 {
				q.mu.Unlock()
				break
			}
			r := q.asleep[0]
			if at := r.next.At; at.After(time.Now()) {
				q.mu.Unlock()
				if at.Before(next) {
					next = at
				}
				break
			}
			urgent := r.next.Urgent
			q.take(r)
			if urgent {
				q.count(r)
			}
			q.mu.Unlock()
			if urgent {
				q.group.Go(func() { q.run(r) })
			} else {
				q.place(r) // much may have happened since it was planned
			}
		}
		timer.Reset(time.Until(next))
	}
}

// serve makes the requests, one at a time. There are as many who do as the pool
// lets requests go together.
func (q *Queue) serve() {
	for {
		q.mu.Lock()
		none := len(q.ready) == 0
		q.mu.Unlock()
		if none {
			select {
			case <-q.work:
				continue
			case <-q.ctx.Done():
				return
			}
		}
		// Only when a request may go, choose which: until then others may have
		// become more urgent.
		if err := q.cfg.Set.SpareBy(q.ctx, q.cfg.Call, q.share, q.cfg.Even); err != nil {
			if q.ctx.Err() == nil {
				log.Fatalf("poll: %v", err) // there is no such Call
			}
			return
		}
		q.mu.Lock()
		if len(q.ready) == 0 {
			q.mu.Unlock()
			continue
		}
		r := q.ready[0]
		q.take(r)
		q.count(r)
		q.mu.Unlock()
		q.run(r)
	}
}

// share is the part of the limit up to which the next row may go.
func (q *Queue) share() float64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.ready) > 0 && q.ready[0].next.Hurry {
		return max(share, q.cfg.Share)
	}
	return q.cfg.Share
}

// count counts a request that goes out. q.mu is held.
func (q *Queue) count(r *Row) {
	q.asked++
	q.late = max(q.late, time.Since(r.next.At))
}

// run makes the request of a row and plans it anew.
func (q *Queue) run(r *Row) {
	give, err := r.ask(q.ctx)
	if q.ctx.Err() != nil {
		return
	}
	q.mu.Lock()
	if err != nil {
		q.failed++
		r.hold = r.after(err)
	} else {
		r.pause = 0
	}
	removed := r.removed
	q.mu.Unlock()
	if give != nil && !removed {
		give()
	}
	q.place(r)
}

// after returns until when a row waits after an error.
func (r *Row) after(err error) time.Time {
	now := time.Now()
	if ban, ok := errors.AsType[*pool.BanError](err); ok {
		return ban.Until
	}
	if errors.Is(err, pool.ErrClosed) {
		return now.Add(closedPause)
	}
	if Refused(err) {
		return now.Add(refusedPause)
	}
	r.pause = min(max(2*r.pause, firstPause), mostPause)
	return now.Add(r.pause)
}

// Refused reports whether an error means that the same request would fail again:
// the exchange does not want it, or we cannot read the reply.
func Refused(err error) bool {
	if e, ok := errors.AsType[*wire.Error](err); ok {
		switch {
		case e.Status >= 500, e.Status == 403, e.Status == 418, e.Status == 429:
			return false
		}
		return true
	}
	if _, ok := errors.AsType[*wire.FormatError](err); ok {
		return true
	}
	return errors.Is(err, wire.ErrArgument)
}

// tell writes the summary.
func (q *Queue) tell() {
	q.mu.Lock()
	rows, asked, failed, late := q.rows, q.asked, q.failed, q.late
	q.asked, q.failed, q.late = 0, 0, 0
	if len(q.ready) > 0 {
		late = max(late, time.Since(q.ready[0].next.At))
	}
	q.mu.Unlock()
	q.log.Info(journal.Polled, "rows", rows, "asked", asked, "failed", failed, "late", late.Round(time.Millisecond))
}

// sleepers is a heap, the first to wake up on top.
type sleepers []*Row

func (h sleepers) Len() int           { return len(h) }
func (h sleepers) Less(i, k int) bool { return h[i].next.At.Before(h[k].next.At) }
func (h sleepers) Swap(i, k int)      { h[i], h[k] = h[k], h[i]; h[i].index, h[k].index = i, k }
func (h *sleepers) Push(r any)        { push((*[]*Row)(h), r) }
func (h *sleepers) Pop() any          { return pop((*[]*Row)(h)) }

// ready is a heap, the one to go first on top.
type ready []*Row

func (h ready) Len() int { return len(h) }
func (h ready) Less(i, k int) bool {
	a, b := &h[i].next, &h[k].next
	if a.Since != b.Since {
		return a.Since < b.Since
	}
	return a.Weight > b.Weight
}
func (h ready) Swap(i, k int) { h[i], h[k] = h[k], h[i]; h[i].index, h[k].index = i, k }
func (h *ready) Push(r any)   { push((*[]*Row)(h), r) }
func (h *ready) Pop() any     { return pop((*[]*Row)(h)) }

func push(h *[]*Row, r any) {
	r.(*Row).index = len(*h)
	*h = append(*h, r.(*Row))
}

func pop(h *[]*Row) any {
	last := len(*h) - 1
	r := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return r
}
