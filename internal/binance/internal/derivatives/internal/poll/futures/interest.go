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

package futures

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/poll"
	"github.com/pequin/exmd/internal/stamp"
)

const (
	// The exchange takes a trade into account 3 to 10 seconds after it: 2.8 to
	// 9.4 for 110 contracts. If it has not after the last of these times, there
	// is nothing to wait for.
	counted = 3 * time.Second
	notYet  = 2 * time.Second
	given   = 20 * time.Second

	// near: the time of the open interest may be a millisecond off that of the
	// trade.
	near = stamp.Time(2 * time.Millisecond)

	// quiet is how often to ask if there are no trades.
	quiet = 5 * time.Minute
)

// contract is one that is followed, and its open interest. That changes only
// with a trade, and its time is the time of the last trade in it. So the first
// trade that is not in it yet tells since when it is out of date.
type contract struct {
	poll      *Poll
	inverse   bool
	symbol    string
	perpetual bool
	active    *activity
	row       *poll.Row // nil: nobody wants the open interest

	// Trades come in thousands a second, so usually they only touch these.
	first atomic.Int64 // the time of the first trade that is not in it yet, or a bit before it; 0: there is none
	last  atomic.Int64 // of the last trade

	mu    sync.Mutex
	asked time.Time  // when the last request that worked began
	from  time.Time  // not before, because of the first trade
	since time.Time  // when we began to wait for a trade
	known stamp.Time // the time of the open interest that we have
}

func newContract(p *Poll, inverse bool, s Symbol, active *activity) *contract {
	c := &contract{poll: p, inverse: inverse, symbol: s.Symbol, perpetual: !quarter(s), active: active}
	if p.h.Interest != nil {
		c.row = p.request.Add(c.symbol, c.plan, c.ask)
	}
	return c
}

func (p *Poll) common(inverse bool) Common {
	if inverse {
		return p.cfg.Inverse
	}
	return p.cfg.Linear
}

// trade takes note of a trade.
func (c *contract) trade(at stamp.Time) {
	c.active.trade(at)
	for {
		last := c.last.Load()
		if int64(at) <= last || c.last.CompareAndSwap(last, int64(at)) {
			break
		}
	}
	// In this order: ask sets first to 0 and then looks at last.
	if c.row == nil || c.first.Load() != 0 {
		return
	}
	c.mu.Lock()
	news := c.first.Load() == 0 && at > c.known
	if news {
		c.since = time.Now()
		c.from = c.since.Add(counted)
		c.first.Store(int64(at))
	}
	c.mu.Unlock()
	if news {
		c.row.Wake()
	}
}

func (c *contract) plan() poll.Plan {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := poll.Plan{Weight: c.active.recent()}
	switch first := stamp.Time(c.first.Load()); {
	case !c.poll.started.Load():
	case c.asked.IsZero():
		p.At = time.Now()
	case first != 0:
		p.At, p.Since = c.asked.Add(notYet), first
		if c.from.After(p.At) {
			p.At = c.from
		}
	default:
		p.At = c.asked.Add(quiet) // it is so rare that it goes first
	}
	return p
}

func (c *contract) ask(ctx context.Context) (func(), error) {
	asked := time.Now()
	o, err := c.poll.common(c.inverse).OpenInterest(ctx, c.symbol)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.asked = asked
	now := time.Now()
	news := o.Time > c.known
	if news {
		c.known, c.since = o.Time, now
	}
	first := c.first.Swap(0)
	if stamp.Time(c.last.Load()) > c.known+near && now.Sub(c.since) < given {
		if news || first == 0 {
			first = max(1, int64(c.known)) // which was the first after this time, we have not kept
		}
		c.first.Store(first)
		c.from = time.Time{}
	}
	if !news {
		return nil, nil
	}
	return func() { c.poll.h.Interest(o) }, nil
}

// step is how far apart the points of statistics are.
const step = stamp.Time(5 * time.Minute)

// kept is how many steps with trades are remembered: more than two days.
const kept = 600

// activity is in which 5 minutes a contract, or the contracts of a pair, had
// trades. The point of a time T is about the 5 minutes before T.
type activity struct {
	current atomic.Int64 // the end of the step of the last trade, in steps
	count   atomic.Int64 // the trades in it

	mu     sync.Mutex
	before int64 // and in the one before it
	ends   []end // of the steps with trades, in order
}

// end is the end of a step.
type end struct {
	at    int64 // in steps
	maybe bool  // nobody knows whether there were trades
}

func (e end) compare(at int64) int { return cmp.Compare(e.at, at) }

// newActivity begins with two steps that may have had trades: until the stream
// is there, nobody knows.
func newActivity(now stamp.Time) *activity {
	a := &activity{}
	if now > 0 {
		at := int64(now/step) + 1
		a.ends = []end{{at, true}, {at + 1, true}}
	}
	return a
}

func (a *activity) trade(at stamp.Time) {
	step := int64(at/step) + 1
	if a.current.Load() == step {
		a.count.Add(1)
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.mark(end{at: step})
	if step > a.current.Load() {
		a.before = a.count.Swap(1)
		a.current.Store(step)
	}
}

// mark takes note of a step. a.mu is held.
func (a *activity) mark(e end) {
	i, found := slices.BinarySearchFunc(a.ends, e.at, end.compare)
	if found {
		a.ends[i].maybe = a.ends[i].maybe && e.maybe
		return
	}
	a.ends = slices.Insert(a.ends, i, e)
	if n := len(a.ends) - kept; n > 0 {
		a.ends = slices.Delete(a.ends, 0, n)
	}
}

// gap: from the last trade until now there may have been others.
func (a *activity) gap(now stamp.Time) {
	last := int64(now/step) + 1
	a.mu.Lock()
	defer a.mu.Unlock()
	for at := max(a.current.Load(), last-kept+1); at <= last; at++ {
		a.mark(end{at, true})
	}
}

// next returns the end of the first step with trades after a point, 0 if there
// is none. maybe: it is not certain that there were any.
func (a *activity) next(after stamp.Time) (at stamp.Time, maybe bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	i, _ := slices.BinarySearchFunc(a.ends, int64(after/step)+1, end.compare)
	if i == len(a.ends) {
		return 0, false
	}
	return stamp.Time(a.ends[i].at) * step, a.ends[i].maybe
}

// recent is how many trades there were lately.
func (a *activity) recent() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.before + a.count.Load()
}
