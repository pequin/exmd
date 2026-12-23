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

package pool

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/pequin/exmd/internal/clock"
	"github.com/pequin/exmd/internal/stamp"
)

var (
	// ErrExhausted: the limit does not free up before the deadline of the
	// request. It is returned at once, not at the deadline, so that there is
	// time left for another way.
	ErrExhausted = errors.New("pool: the limit is used up")

	// ErrBanned: the exchange has banned the IP (status 418). The error is a
	// *BanError, which knows until when.
	ErrBanned = errors.New("pool: the exchange has banned this address")

	// ErrClosed: the limits have not been received from the exchange yet.
	ErrClosed = errors.New("pool: the limits are not loaded")

	// ErrTooHeavy: the request alone is over the limit.
	ErrTooHeavy = errors.New("pool: the request is heavier than the limit")
)

// BanError is ErrBanned with the moment when the ban ends. Until then every
// request is refused at once: a ban lasts up to three days, and a request sent
// during it makes it longer.
type BanError struct {
	Until time.Time // of the monotonic clock of the process
}

func (e *BanError) Error() string {
	return fmt.Sprintf("%v for %v more", ErrBanned, max(0, time.Until(e.Until)).Round(time.Second))
}

func (e *BanError) Is(target error) bool { return target == ErrBanned }

const (
	statusTooMany = 429
	statusBanned  = 418

	// For a 429 or 418 that does not say how long to wait. The shortest ban of
	// the exchange is two minutes.
	defaultPause = time.Minute
	defaultBan   = 2 * time.Minute

	// The end of a ban is told in whole seconds, maybe rounded down, and a
	// request that comes too early makes the ban longer.
	banMargin = time.Second
)

// Reply is what the exchange says about the limits in a reply.
type Reply struct {
	Status int
	Used   []Usage // nothing if the reply does not tell or cannot be trusted

	Server stamp.Time    // the time of the exchange; 0 if the reply has none
	Unit   time.Duration // the precision of Server

	// How long to wait after 429 and 418. The header of REST tells how long,
	// WS-API and the text of a ban until what moment of the exchange. If both
	// are here, the longer one holds.
	RetryAfter time.Duration
	RetryAt    stamp.Time

	// The error of the exchange, for the log.
	Code int
	Text string
}

// Usage is how much weight is used in the current interval of a window.
type Usage struct {
	Every time.Duration
	Count int
}

// pool is one counter of the exchange. It belongs to a Set.
type pool struct {
	name     string
	clock    *clock.Clock
	reserve  float64
	trusted  bool          // replies tell what is used
	parallel int           // how many requests may be on their way at a time
	wake     chan struct{} // the holder must look again: the limits changed or a ban came

	mu      sync.Mutex
	open    bool
	windows []*window
	busy    bool // a request holds the pool: until it is charged, and the last of parallel until the end of one of them
	away    int  // requests on their way
	full    bool // there are parallel of them
	queue   []*waiter
	paused  time.Time // after 429
	banned  time.Time // after 418
	blocked time.Time // the request that holds the pool waits until then
	last    Reply     // the last one with Used and Server, for windows yet to come
}

type waiter struct {
	ready    chan struct{} // closed when the pool is handed over or err is set
	err      error
	deadline time.Time // zero: none
}

func newPool(name string, windows []Window, reserve float64, trusted, open bool, parallel int) *pool {
	p := &pool{
		name: name, clock: clock.New(), reserve: reserve, trusted: trusted, open: open,
		parallel: max(1, parallel), wake: make(chan struct{}, 1),
	}
	for _, w := range windows {
		p.windows = append(p.windows, newWindow(w))
	}
	return p
}

// hold is the pool in the hands of one request.
type hold struct {
	pool     *pool
	cost     Cost
	earliest stamp.Time // the time of the exchange when the request left was not before it
}

// acquire takes the pool, waits until cost fits and charges it. service lets
// the request through while the pool is closed.
func (p *pool) acquire(ctx context.Context, cost Cost, service bool) (*hold, error) {
	if err := p.enter(ctx); err != nil {
		return nil, err
	}
	for {
		wait, err := p.charge(cost, service)
		if err != nil {
			p.leave()
			return nil, err
		}
		if wait == 0 {
			earliest, _, _ := p.clock.Now()
			p.depart()
			return &hold{p, cost, earliest}, nil
		}
		until := time.Now().Add(wait)
		if deadline, ok := ctx.Deadline(); ok && deadline.Before(until) {
			p.leave()
			return nil, ErrExhausted
		}
		p.mu.Lock()
		p.blocked = until
		p.mu.Unlock()
		p.dismiss(ErrExhausted, func(w *waiter) bool { return !w.deadline.IsZero() && w.deadline.Before(until) })

		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-p.wake:
		case <-ctx.Done():
			timer.Stop()
			p.leave()
			return nil, ctx.Err()
		}
		timer.Stop()
	}
}

// enter waits in the queue for the pool to be free.
func (p *pool) enter(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.Lock()
	if !p.busy {
		p.busy = true
		p.mu.Unlock()
		return nil
	}
	w := &waiter{ready: make(chan struct{})}
	w.deadline, _ = ctx.Deadline()
	if !w.deadline.IsZero() && w.deadline.Before(p.blocked) {
		p.mu.Unlock()
		return ErrExhausted
	}
	p.queue = append(p.queue, w)
	p.mu.Unlock()

	select {
	case <-w.ready:
		return w.err
	case <-ctx.Done():
	}
	p.mu.Lock()
	i := slices.Index(p.queue, w)
	if i >= 0 {
		p.queue = slices.Delete(p.queue, i, i+1)
	}
	p.mu.Unlock()
	if i < 0 { // the pool was handed over, or the waiter dismissed, at the same moment
		if <-w.ready; w.err != nil {
			return w.err
		}
		p.leave()
	}
	return ctx.Err()
}

// depart lets the next request in, if one more may be on its way.
func (p *pool) depart() {
	p.mu.Lock()
	p.away++
	p.full = p.away >= p.parallel
	full := p.full
	p.mu.Unlock()
	if !full {
		p.leave()
	}
}

// arrive lets the next request in, if it waits for the end of this one.
func (p *pool) arrive() {
	p.mu.Lock()
	p.away--
	full := p.full
	p.full = false
	p.mu.Unlock()
	if full {
		p.leave()
	}
}

// leave hands the pool over to the next in the queue.
func (p *pool) leave() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.blocked = time.Time{}
	if len(p.queue) == 0 {
		p.busy = false
		return
	}
	w := p.queue[0]
	p.queue = slices.Delete(p.queue, 0, 1)
	close(w.ready)
}

// dismiss sends away those in the queue who have nothing to wait for.
func (p *pool) dismiss(err error, which func(*waiter) bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.queue = slices.DeleteFunc(p.queue, func(w *waiter) bool {
		if !which(w) {
			return false
		}
		w.err = err
		close(w.ready)
		return true
	})
}

// charge adds cost to every window and returns 0, or returns how long to wait
// before trying again.
func (p *pool) charge(cost Cost, service bool) (time.Duration, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	p.blocked = time.Time{}
	if now.Before(p.banned) {
		return 0, &BanError{p.banned}
	}
	if wait := p.paused.Sub(now); !p.paused.IsZero() && wait > 0 {
		return wait, nil
	}
	if !p.open && !service {
		return 0, ErrClosed
	}

	earliest, _, timed := p.clock.Now()
	var wait time.Duration
	for _, w := range p.windows {
		n := cost.of(w.Kind)
		if n == 0 {
			continue
		}
		limit := w.room(p.reserve)
		if n > limit {
			return 0, ErrTooHeavy
		}
		if w.Sliding {
			w.slide(now)
			wait = max(wait, w.frees(now, n, limit))
			continue
		}
		if !timed {
			if !service {
				return 0, ErrClosed
			}
			continue
		}
		w.roll(w.indexOf(earliest))
		if w.used+n > limit {
			d, _ := p.clock.Until(stamp.Time((w.index + 1) * int64(w.Every)))
			wait = max(wait, d, 1)
		}
	}
	if wait > 0 {
		return wait, nil
	}
	for _, w := range p.windows {
		w.used += cost.of(w.Kind)
		w.away += cost.of(w.Kind)
	}
	return 0, nil
}

// refund takes back the charge of a request that has not been sent.
func (h *hold) refund() {
	p := h.pool
	p.mu.Lock()
	for _, w := range p.windows {
		n := h.cost.of(w.Kind)
		w.away = max(0, w.away-n)
		if w.Sliding {
			w.slide(time.Now())
		} else {
			w.used = max(0, w.used-n)
		}
	}
	p.mu.Unlock()
	p.arrive()
}

// result is what is known when a request has ended.
type result struct {
	measured bool
	weight   int // that the exchange has charged for the request, if measured

	// Of the window that the request counts in, the first one if several.
	cost     int
	expected int // used by our count, before the reply
	used     int // and after it
	limit    int

	wait time.Duration // after 429
}

// done settles the request and lets the next one in. r is nil if there was no
// reply. The clock has seen the reply already.
func (h *hold) done(now time.Time, r *Reply) (res result) {
	p := h.pool
	_, latest, timed := p.clock.Now()

	p.mu.Lock()
	var shown *window
	for _, w := range p.windows {
		n := h.cost.of(w.Kind)
		if n > 0 && shown == nil {
			shown = w
			res.cost, res.expected = n, w.used
		}
		w.away = max(0, w.away-n) // the window may be newer than the request
		if w.Sliding {
			if at := now; n > 0 {
				if r == nil {
					at = at.Add(lateness)
				}
				w.spent = append(w.spent, spent{at, n})
			}
			w.slide(now)
			continue
		}
		if r == nil && n > 0 {
			w.late = append(w.late, spent{now, n})
		}
		if !timed {
			continue
		}
		if m, measured := w.settle(n, h.earliest, latest, r, p.trusted, w.overdue(now)); measured {
			res.weight, res.measured = m, true
		}
	}
	if shown != nil {
		res.used, res.limit = shown.used, shown.Limit
	}
	if r != nil {
		if len(r.Used) > 0 && !r.Server.IsZero() {
			p.last = *r
		}
		if r.Status == statusTooMany {
			res.wait = p.pause(r)
			p.paused = now.Add(res.wait)
		}
	}
	p.mu.Unlock()
	p.arrive()
	return res
}

// settle brings a calendar window in line with a reply, r, to a request that
// cost n and was with the exchange at some moment from earliest to latest.
// overdue is what the count in the reply may lack.
func (w *window) settle(n int, earliest, latest stamp.Time, r *Reply, trusted bool, overdue int) (weight int, ok bool) {
	first := w.index
	if first == unknown {
		first = w.indexOf(latest)
	} else if i := w.indexOf(earliest); !earliest.IsZero() && i > first {
		first = i
	}
	last := w.indexOf(latest)
	if r == nil {
		// The exchange may get to a request even after we stop waiting for it.
		last++
	}

	// Which interval the reply speaks about, if that is certain.
	about := int64(unknown)
	if r != nil && !r.Server.IsZero() {
		if i := w.indexOf(r.Server); i == w.indexOf(r.Server+stamp.Time(max(r.Unit, 1))-1) {
			about = i
		}
	}
	if about == unknown && first == last {
		about = first
	}

	switch {
	case about > w.index:
		fresh := w.index != unknown
		w.roll(about)
		if fresh {
			w.used += n
		}
	case about != unknown && about < w.index:
		// An earlier reply had a time from the future, or the clocks of two
		// machines of the exchange differ a little. Go back, or the window
		// would stand still until that future comes.
		next := 0
		if about == w.index-1 {
			next = w.used - n
		}
		w.index, w.next, w.known = about, next, false
	}
	if last > w.index {
		w.next += n
	}

	count, told := 0, false
	if r != nil && trusted && w.Kind == Weight {
		for _, u := range r.Used {
			if u.Every == w.Every && u.Count >= 0 {
				count, told = u.Count, true
			}
		}
	}
	switch {
	case !told:
		w.known = false
	case about == unknown:
		w.used, w.known = max(w.used, count+overdue), false
	default:
		if w.known && count >= w.reported {
			weight, ok = count-w.reported, true
		}
		w.used, w.reported, w.known = count+overdue, count, true
	}
	return weight, ok
}

// pause is how long the exchange asks to wait. p.mu is held.
func (p *pool) pause(r *Reply) time.Duration {
	wait := r.RetryAfter
	if !r.RetryAt.IsZero() {
		if d, ok := p.clock.Until(r.RetryAt); ok {
			wait = max(wait, d)
		}
	}
	switch {
	case wait > 0 && r.Status == statusBanned:
		return wait + banMargin
	case wait > 0:
		return wait
	case r.Status == statusBanned:
		return defaultBan
	default:
		return defaultPause
	}
}

// ban stops the pool until the given moment.
func (p *pool) ban(until time.Time) {
	p.mu.Lock()
	if until.After(p.banned) {
		p.banned = until
	}
	until = p.banned
	p.mu.Unlock()
	p.dismiss(&BanError{until}, func(*waiter) bool { return true })
	p.notify()
}

// limit replaces the windows by those that the exchange has now, and opens the
// pool. A window that stays keeps what is used of it.
func (p *pool) limit(windows []Window) {
	p.mu.Lock()
	old := p.windows
	p.windows = nil
	for _, limit := range windows {
		i := slices.IndexFunc(old, func(w *window) bool {
			return w.Kind == limit.Kind && w.Every == limit.Every && w.Sliding == limit.Sliding
		})
		if i >= 0 {
			old[i].Limit = limit.Limit
			p.windows = append(p.windows, old[i])
			continue
		}
		w := newWindow(limit)
		for _, u := range p.last.Used {
			if u.Every == w.Every && w.Kind == Weight && u.Count >= 0 && !w.Sliding {
				w.index, w.used = w.indexOf(p.last.Server), u.Count
			}
		}
		if w.index == unknown {
			// Nothing is known of the new window. Whatever is used of the old
			// ones may have been used in it, too.
			for _, o := range old {
				if o.Kind == w.Kind {
					w.used = max(w.used, o.used)
				}
			}
			if w.Sliding && w.used > 0 {
				w.spent = []spent{{time.Now(), w.used}}
			}
		}
		p.windows = append(p.windows, w)
	}
	p.open = true
	p.mu.Unlock()
	p.notify()
}

func (p *pool) notify() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}
