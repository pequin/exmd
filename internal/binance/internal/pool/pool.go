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
	Until time.Time // of the monotonic clock of the process; to show it, take Until.UTC()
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
	wake     chan struct{} // the holder must look again: the limits changed, a ban came, or a request has ended

	mu      sync.Mutex
	open    bool
	windows []*window
	busy    bool // a request holds the pool: until it is charged, and the last of parallel until the end of one of them
	away    int  // requests on their way
	left    int  // how many have ever left
	full    bool // no more may leave until one of them ends
	queue   []*waiter
	paused  time.Time     // after 429
	banned  time.Time     // after 418
	blocked time.Time     // the request that holds the pool waits until then
	spared  time.Time     // the next of those that can wait may go from then on
	freed   chan struct{} // closed when nobody holds the pool any more, or it opens; nil if nobody wants to know
	last    Reply         // the last one with Used and Server, for windows yet to come
}

type waiter struct {
	ready    chan struct{} // closed when the pool is handed over or err is set
	err      error
	deadline time.Time   // zero: none
	later    func() bool // see acquire
}

// waits reports whether others go first.
func (w *waiter) waits() bool { return w.later != nil && w.later() }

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
	sent     time.Time
	number   int  // of the requests of the pool
	alone    bool // no other was on its way when it left

	contradicts bool // the time in the reply contradicts what the clock believed
}

// patience is how long a request that wants to go alone waits for the others
// to end.
const patience = 2 * time.Second

const (
	// kept is the share of a sliding window that is left to those who cannot
	// wait: when they come, those who can must not have used it all up.
	kept = 0.1

	// turning is how often one who holds the pool and lets others go first, asks
	// whether he still can.
	turning = time.Second
)

// acquire takes the pool, waits until cost fits and charges it. service lets
// the request through while the pool is closed. alone asks that no other
// request be on its way together with this one; that is not certain. As long as
// later says yes, those go first of whom it says no or who have none. It is
// called under the lock of the pool.
func (p *pool) acquire(ctx context.Context, cost Cost, service, alone bool, later func() bool) (*hold, error) {
	if err := p.enter(ctx, later); err != nil {
		return nil, err
	}
	self := &waiter{later: later}
	patient := time.Now().Add(patience)
	for {
		if wait := time.Until(patient); alone && wait > 0 && p.others() {
			if err := p.sleep(ctx, wait); err != nil {
				p.leave()
				return nil, err
			}
			continue
		}
		waits := self.waits()
		wait, certain, err := p.charge(cost, service, waits)
		if err != nil {
			p.leave()
			return nil, err
		}
		if wait == 0 {
			return p.depart(cost, alone), nil
		}
		if waits {
			if yielded, err := p.yield(ctx, later); err != nil {
				return nil, err
			} else if yielded {
				continue
			}
		}
		if certain {
			until := time.Now().Add(wait)
			if deadline, ok := ctx.Deadline(); ok && deadline.Before(until) {
				p.leave()
				return nil, ErrExhausted
			}
			if !waits { // else others may go sooner
				p.mu.Lock()
				p.blocked = until
				p.mu.Unlock()
				p.dismiss(ErrExhausted, func(w *waiter) bool { return !w.deadline.IsZero() && w.deadline.Before(until) })
			}
		}
		if waits {
			wait = min(wait, turning)
		}
		if err := p.sleep(ctx, wait); err != nil {
			p.leave()
			return nil, err
		}
	}
}

// sleep waits until it is time for the holder of the pool to look again.
func (p *pool) sleep(ctx context.Context, wait time.Duration) error {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-p.wake:
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

// others reports whether requests are on their way.
func (p *pool) others() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.away > 0
}

// enter waits in the queue for the pool to be free.
func (p *pool) enter(ctx context.Context, later func() bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.Lock()
	if !p.busy {
		p.busy = true
		p.mu.Unlock()
		return nil
	}
	w := newWaiter(ctx, later)
	if !w.deadline.IsZero() && w.deadline.Before(p.blocked) {
		p.mu.Unlock()
		return ErrExhausted
	}
	p.queue = append(p.queue, w)
	p.mu.Unlock()
	p.notify() // the holder may let it go first
	return p.await(ctx, w)
}

func newWaiter(ctx context.Context, later func() bool) *waiter {
	w := &waiter{ready: make(chan struct{}), later: later}
	w.deadline, _ = ctx.Deadline()
	return w
}

// yield hands the pool over to one in the queue who cannot wait, if there is
// one, and waits until it comes back, before all others who can.
func (p *pool) yield(ctx context.Context, later func() bool) (yielded bool, err error) {
	p.mu.Lock()
	i := p.urgent()
	if i < 0 {
		p.mu.Unlock()
		return false, nil
	}
	next, w := p.queue[i], newWaiter(ctx, later)
	p.queue = slices.Insert(slices.Delete(p.queue, i, i+1), 0, w)
	close(next.ready)
	p.mu.Unlock()
	return true, p.await(ctx, w)
}

// urgent finds the first in the queue who cannot wait; -1: there is none. p.mu
// is held.
func (p *pool) urgent() int {
	return slices.IndexFunc(p.queue, func(w *waiter) bool { return !w.waits() })
}

// await waits until the pool is handed over to w, who is in the queue.
func (p *pool) await(ctx context.Context, w *waiter) error {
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

// depart sends a request off, and lets the next one in if it may go together
// with this one.
func (p *pool) depart(cost Cost, alone bool) *hold {
	h := &hold{pool: p, cost: cost, sent: time.Now()}
	h.earliest, _, _ = p.clock.Now()
	p.mu.Lock()
	h.alone = p.away == 0
	p.away++
	p.left++
	h.number = p.left
	p.full = p.away >= p.parallel || alone && h.alone
	full := p.full
	p.mu.Unlock()
	if !full {
		p.leave()
	}
	return h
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
	} else {
		p.notify() // there may be room now
	}
}

// leave hands the pool over to the next in the queue who cannot wait, or to the
// first of those who can.
func (p *pool) leave() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.blocked = time.Time{}
	if len(p.queue) == 0 {
		p.busy = false
		p.tell()
		return
	}
	i := max(0, p.urgent())
	w := p.queue[i]
	p.queue = slices.Delete(p.queue, i, i+1)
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
// before trying again. It is not certain that the wait is that long if the end
// of a request on its way may make room. waits: the request is one that lets
// others go first.
func (p *pool) charge(cost Cost, service, waits bool) (wait time.Duration, certain bool, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	p.blocked = time.Time{}
	if now.Before(p.banned) {
		return 0, true, &BanError{p.banned}
	}
	if wait := p.paused.Sub(now); !p.paused.IsZero() && wait > 0 {
		return wait, true, nil
	}
	if !p.open && !service {
		return 0, true, ErrClosed
	}

	earliest, _, timed := p.clock.Now()
	for _, w := range p.windows {
		n := cost.of(w.Kind)
		if n == 0 {
			continue
		}
		limit := w.room(p.reserve)
		if n > limit {
			return 0, true, ErrTooHeavy
		}
		if w.Sliding {
			w.slide(now)
			if waits {
				limit = max(n, limit-int(float64(limit)*kept))
			}
			if d := w.frees(now, n, limit); d > 0 {
				wait, certain = max(wait, d), true
			}
			continue
		}
		if !timed {
			if !service {
				return 0, true, ErrClosed
			}
			continue
		}
		w.roll(w.indexOf(earliest))
		if w.used+n > limit {
			d, _ := p.clock.Until(stamp.Time((w.index + 1) * int64(w.Every)))
			wait = max(wait, d, 1)
			certain = certain || w.used-w.away+n > limit
		}
	}
	if wait > 0 {
		return wait, certain, nil
	}
	for _, w := range p.windows {
		w.used += cost.of(w.Kind)
		w.away += cost.of(w.Kind)
	}
	return 0, true, nil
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
			w.count()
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
	alone := h.alone && h.number == p.left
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
		if !timed {
			latest = 0
		}
		if m, measured := w.settle(h, n, now, latest, r, p.trusted); measured && alone {
			res.weight, res.measured = m, true
		}
	}
	if shown != nil {
		res.used, res.limit = shown.used, shown.Limit
	}
	if r != nil {
		if len(r.Used) > 0 && r.Server > p.last.Server {
			p.last = *r
		}
		if r.Status == statusTooMany {
			res.wait = p.pause(r)
			p.paused = later(p.paused, now.Add(res.wait))
		}
	}
	p.mu.Unlock()
	p.arrive()
	return res
}

// settle brings a calendar window in line with the end of a request that cost
// n. It was with the exchange at some moment up to latest, the time of the
// exchange now; 0 if that is not known. The weight that it returns is right if
// no other request was on its way.
func (w *window) settle(h *hold, n int, now time.Time, latest stamp.Time, r *Reply, trusted bool) (weight int, ok bool) {
	defer w.count()
	if latest == 0 {
		w.miss(missing{n, 0, forever, now.Add(lateness)})
		return 0, false
	}
	// The exchange may have counted the request in one of these intervals.
	first, last := int64(0), w.indexOf(latest)
	if !h.earliest.IsZero() {
		first = w.indexOf(h.earliest)
	}

	// The one that the reply speaks about, if that is certain.
	about := int64(unknown)
	if r != nil && !r.Server.IsZero() {
		if i := w.indexOf(r.Server); i == w.indexOf(r.Server+stamp.Time(max(r.Unit, 1))-1) {
			about = i
		}
	}
	if about == unknown && r != nil && first == last {
		about = first
	}

	count, told := 0, false
	if r != nil && trusted && w.Kind == Weight {
		for _, u := range r.Used {
			if u.Every == w.Every && u.Count >= 0 {
				count, told = u.Count, true
			}
		}
	}

	if h.contradicts && w.index != unknown && (last != w.index || about != unknown && about != w.index) {
		w.doubt(last, now)
		about, first = unknown, last
	}
	if about > w.index {
		w.roll(about)
	}

	switch {
	case r == nil:
		// The exchange may get to a request even after we stop waiting for it.
		w.miss(missing{n, min(first, w.index), last + 1, now.Add(lateness)})
	case told && about != unknown:
		if before, known := w.told[about]; known && about == w.index && len(w.missing) == 0 && count >= before {
			weight, ok = count-before, true
		}
		w.tell(about, count, h.sent)
		w.miss(missing{n, about + 1, last, now}) // near the turn the machine that counts may be ahead
	case told:
		w.miss(missing{n, min(first, w.index), last, now})
		// The count is of one of these intervals.
		for i := w.index; i <= last; i++ {
			// An interval begins at 0. A count that goes on from the one before
			// is of that one: nobody uses up so much in the moment since. Without
			// this the new interval would seem used up, and all would wait for
			// the next.
			if before, known := w.told[i-1]; known && i > first && count >= before {
				break
			}
			w.miss(missing{count - w.ended(i), i, i, now})
		}
	case about != unknown:
		w.miss(missing{n, about, max(about, last), now})
	default:
		w.miss(missing{n, min(first, w.index), last, now})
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
		var most int // used of the old windows, besides what is on its way
		for _, o := range old {
			if o.Kind == w.Kind {
				w.away = max(w.away, o.away)
				most = max(most, o.used-o.away)
			}
		}
		for _, u := range p.last.Used {
			if u.Every == w.Every && w.Kind == Weight && u.Count >= 0 && !w.Sliding {
				w.index = w.indexOf(p.last.Server)
				w.told[w.index] = u.Count
			}
		}
		switch {
		case w.Sliding:
			if most > 0 {
				w.spent = []spent{{time.Now(), most}}
			}
			w.slide(time.Now())
		case w.index == unknown:
			// Nothing is known of the new window. Whatever is used of the old
			// ones may have been used in it, too.
			w.miss(missing{most, 0, forever, time.Now()})
			w.count()
		default:
			w.count()
		}
		p.windows = append(p.windows, w)
	}
	p.open = true
	p.tell()
	p.mu.Unlock()
	p.notify()
}

// spare waits until a request that can wait may be made: nobody else wants the
// pool, and no more than share of the limit will be used. even spreads such
// requests over the whole of a calendar window. share is asked anew once a second
// at least.
func (p *pool) spare(ctx context.Context, cost Cost, share func() float64, even bool) error {
	for {
		wait, freed := p.hinders(cost, share(), even)
		if wait <= 0 {
			return ctx.Err()
		}
		// What there is to wait for may change, so look again now and then.
		timer := time.NewTimer(min(wait, time.Second))
		select {
		case <-timer.C:
		case <-freed:
		case <-ctx.Done():
		}
		timer.Stop()
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

// hinders returns how long to wait before looking again, or 0 if such a request
// may be made now; then the next one has to wait for its turn. freed is closed
// when it is worth looking earlier.
func (p *pool) hinders(cost Cost, share float64, even bool) (wait time.Duration, freed <-chan struct{}) {
	const unknown = time.Second
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.freed == nil {
		p.freed = make(chan struct{})
	}
	now := time.Now()
	stopped := max(p.banned.Sub(now), p.paused.Sub(now), p.spared.Sub(now))
	switch {
	case !p.open || p.busy:
		return unknown, p.freed
	case stopped > 0:
		return stopped, p.freed
	}
	var pause time.Duration
	earliest, _, timed := p.clock.Now()
	for _, w := range p.windows {
		n := cost.of(w.Kind)
		if n == 0 {
			continue
		}
		limit := max(n, int(float64(w.room(p.reserve))*share))
		if w.Sliding {
			w.slide(now)
			wait = max(wait, w.frees(now, n, limit))
			continue
		}
		if !timed {
			return unknown, p.freed
		}
		w.roll(w.indexOf(earliest))
		left, _ := p.clock.Until(stamp.Time((w.index + 1) * int64(w.Every)))
		if w.used+n > limit {
			wait = max(wait, left, 1)
		} else if even {
			pause = max(pause, left*time.Duration(n)/time.Duration(limit-w.used))
		}
	}
	if wait == 0 {
		p.spared = now.Add(pause)
	}
	return wait, p.freed
}

// tell wakes those who wait in spare. p.mu is held.
func (p *pool) tell() {
	if p.freed != nil {
		close(p.freed)
		p.freed = nil
	}
}

func (p *pool) notify() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}
