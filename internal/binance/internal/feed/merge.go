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

package feed

import (
	"bytes"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/market"
)

const (
	// none is the number of the last event when there was none. Numbers of the
	// exchange start at 0, so none+1 is where to look from.
	none = -1

	// patience is how long an event waits at most for those before it, and look
	// how often it is checked whether there is any use in waiting on.
	patience = 2 * time.Second
	look     = 50 * time.Millisecond

	// Numbers that go down are repeats of a copy that is late, or the exchange
	// has started to count anew. It has if nothing newer has come for the time
	// idle and then proof events come over a connection that is not behind.
	idle  = time.Minute
	proof = 3

	// A lane without an event for laneFor is forgotten: its option has expired
	// long ago. Whenever a new one comes, but not more often than laneEvery, the
	// old ones are looked for.
	laneFor   = 7 * 24 * time.Hour
	laneEvery = time.Hour
)

// carrier is what a stream wants to know of a connection. It is a session.Conn.
type carrier interface {
	Settled(t time.Time) bool
	Behind() time.Duration
}

// stream is one symbol, or several in one, see Order.Lane. It makes one stream
// of all the copies that come over several connections: the first copy to bring
// an event wins, the others are dropped by their number. If a copy runs ahead
// over a hole, its events wait as long as another copy may still bring what is
// missing.
type stream[E any] struct {
	f            *Feed[E]
	symbol, name string // "BTCUSDT", "btcusdt@trade"

	mu      sync.Mutex // held while an event is given out, so that they go one by one
	lane[E]            // of the events that name none; of a stream with others, last is that of any
	lanes   map[string]*lane[E]
	swept   int64      // when old lanes were looked for last, by Feed.now
	spare   *parser[E] // for events that have waited
	waking  bool       // a timer runs for them

	wanted atomic.Bool // it is so between Add and Remove
	fresh  atomic.Bool // forget the past before the next event

	copies struct { // its lock is never held for long
		sync.Mutex
		links []*link[E]
		blind bool // no copy is alive, or none has been yet
		begun bool // one has been
	}

	// Of the dispatcher.
	seats   [2]seat[E]
	load    float64 // bytes a second
	removed time.Time
}

// lane is events with numbers that go on. All of it is under stream.mu, but
// last and at may be read without.
type lane[E any] struct {
	symbol  string             // for a Gap
	last    atomic.Int64       // the number of the last event given out
	at      atomic.Int64       // when that was, by Feed.now
	held    []held             // those that wait, in order
	tops    map[*link[E]]int64 // while some do: the highest number that a copy has brought over a hole
	strikes int                // how many times in a row the numbers looked as if they had started anew
}

func (n *lane[E]) forget() {
	n.last.Store(none)
	n.held, n.tops, n.strikes = nil, nil, 0
}

// link is a stream on one connection: one copy.
type link[E any] struct {
	stream *stream[E]
	place  *place[E]
	pace   carrier

	heard atomic.Bool // it has brought something

	live  bool      // the exchange has confirmed the subscription; under copies
	since time.Time // when it has; under copies
	whole time.Time // since when this copy, and those before it, have brought everything; under copies
}

// held is an event that waits.
type held struct {
	order Order
	at    time.Time
	data  []byte
}

// parser reads events, one at a time.
type parser[E any] struct {
	r wire.Reader
	e E
}

func (p *parser[E]) read(kind *Kind[E], symbol string, data []byte) error {
	p.r.Reset(data)
	kind.Read(&p.r, symbol, &p.e)
	return p.r.End()
}

// repeated reports, without a lock, whether the event with this number is not
// needed. If in doubt, it says no.
func (s *stream[E]) repeated(n int64) bool {
	last := s.last.Load()
	return last != none && n < last+s.f.kind.Apart && !s.fresh.Load() && s.f.now()-s.at.Load() < int64(idle)
}

// take takes an event that has come over a link. e is the event and data its
// text; neither is kept.
func (s *stream[E]) take(by *link[E], o Order, e *E, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.wanted.Load() || s.f.closed.Load() {
		return
	}
	if s.fresh.Swap(false) {
		s.forget()
		s.lanes = nil
	}
	n := s.laneOf(o)
	last := n.last.Load()
	switch {
	case last != none && o.Last < last+s.f.kind.Apart:
		if !s.anew(n, by, o, last) {
			s.f.repeats.Add(1)
			return
		}
		s.f.log.Warn(journal.Restarted, journal.Stream, s.name, "symbol", n.symbol, "last", last, "now", o.First)
		n.held, n.tops = nil, nil
		if !s.f.kind.Newest {
			s.f.gap(market.Gap{Symbol: n.symbol, After: last, Next: o.First})
		}
		s.give(n, o, e)
	case s.f.kind.Newest || n.follows(o):
		s.give(n, o, e)
	default:
		if n.tops == nil {
			n.tops = map[*link[E]]int64{}
		}
		n.tops[by] = max(n.tops[by], o.Last)
		i, double := slices.BinarySearchFunc(n.held, o, func(h held, o Order) int { return int(h.order.Last - o.Last) })
		if double {
			s.f.repeats.Add(1)
			return
		}
		n.held = slices.Insert(n.held, i, held{o, time.Now(), bytes.Clone(data)})
		s.f.waited.Add(1)
	}
	s.release(n)
}

// laneOf returns the lane of an event.
func (s *stream[E]) laneOf(o Order) *lane[E] {
	if o.Lane == "" {
		return &s.lane
	}
	n := s.lanes[o.Lane]
	if n == nil {
		if s.lanes == nil {
			s.lanes = map[string]*lane[E]{}
		}
		if now := s.f.now(); now-s.swept >= int64(laneEvery) {
			s.swept = now
			maps.DeleteFunc(s.lanes, func(_ string, n *lane[E]) bool { return len(n.held) == 0 && now-n.at.Load() >= int64(laneFor) })
		}
		n = &lane[E]{symbol: o.Lane}
		n.last.Store(none)
		s.lanes[o.Lane] = n
	}
	return n
}

// follows reports whether nothing is missing between the last event and this
// one.
func (n *lane[E]) follows(o Order) bool {
	last := n.last.Load()
	switch {
	case last == none:
		return true
	case o.Prev != 0:
		return o.Prev <= last
	default:
		return o.First <= last+1
	}
}

func (s *stream[E]) give(n *lane[E], o Order, e *E) {
	n.last.Store(o.Last)
	n.at.Store(s.f.now())
	n.strikes = 0
	if n != &s.lane {
		s.last.Store(o.Last)
	}
	if o.Void {
		return
	}
	s.f.events.Add(1)
	s.f.emit(e)
}

// anew reports whether the exchange has started to count anew.
func (s *stream[E]) anew(n *lane[E], by *link[E], o Order, last int64) bool {
	if o.Void || o.Last >= last || s.f.now()-n.at.Load() < int64(idle) || by.pace.Behind() >= time.Second {
		n.strikes = 0
		return false
	}
	n.strikes++
	return n.strikes >= proof
}

// release gives out those of the held events of a lane that have nothing to
// wait for any more. s.mu is held.
func (s *stream[E]) release(n *lane[E]) {
	for len(n.held) > 0 && !s.f.closed.Load() && s.wanted.Load() {
		h := n.held[0]
		last := n.last.Load()
		if h.order.Last > last {
			if !n.follows(h.order) {
				if s.hope(n, &h) {
					s.wake()
					return
				}
				s.doubt(n, &h)
				s.f.gaps.Add(1)
				s.f.log.Warn(journal.Gap, journal.Stream, s.name, "symbol", n.symbol, "after", last, "next", h.order.First, "waited", time.Since(h.at))
				s.f.gap(market.Gap{Symbol: n.symbol, After: last, Next: h.order.First})
			}
			if s.spare == nil {
				s.spare = &parser[E]{}
			}
			// It has been read once, so there is no error.
			_ = s.spare.read(&s.f.kind, s.symbol, h.data)
			s.give(n, h.order, &s.spare.e)
		}
		n.held = n.held[1:]
	}
	n.held, n.tops = nil, nil
}

// hope reports whether a copy may still bring what is missing before h: one
// that has not passed this place, as that has which brought h, and has not
// brought all that was sent to it before h came.
func (s *stream[E]) hope(n *lane[E], h *held) bool {
	if time.Since(h.at) >= patience {
		return false
	}
	s.copies.Lock()
	defer s.copies.Unlock()
	return slices.ContainsFunc(s.copies.links, func(l *link[E]) bool {
		return n.tops[l] < h.order.First && !l.pace.Settled(h.at)
	})
}

// doubt notes that a copy has been given up while it was behind: what is missing
// may still come over it, too late. Then no copy proves anything of the past any
// more, see unbroken: that another one does not have it does not mean that the
// exchange has not sent it.
func (s *stream[E]) doubt(n *lane[E], h *held) {
	s.copies.Lock()
	defer s.copies.Unlock()
	if slices.ContainsFunc(s.copies.links, func(l *link[E]) bool { return n.tops[l] < h.order.First && !l.pace.Settled(h.at) }) {
		for _, l := range s.copies.links {
			l.whole = time.Now()
		}
	}
}

// wake has release called again soon. s.mu is held.
func (s *stream[E]) wake() {
	if s.waking {
		return
	}
	s.waking = true
	time.AfterFunc(look, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.waking = false
		s.release(&s.lane)
		for _, n := range s.lanes {
			s.release(n)
		}
	})
}

// attach adds a copy: from now on it may bring events.
func (s *stream[E]) attach(l *link[E]) {
	s.copies.Lock()
	defer s.copies.Unlock()
	s.copies.links = append(s.copies.links, l)
}

// confirm tells that the subscription of a copy works. For a stream so quiet
// that a hole would not show for weeks, the time when no copy was alive counts
// as one.
func (s *stream[E]) confirm(l *link[E]) {
	s.copies.Lock()
	if l.live || !slices.Contains(s.copies.links, l) {
		s.copies.Unlock()
		return
	}
	l.live, l.since = true, time.Now()
	l.whole = l.since
	blind, begun := s.copies.blind, s.copies.begun
	s.copies.blind, s.copies.begun = false, true
	s.copies.Unlock()
	if blind && s.f.kind.Silent {
		s.tell(begun)
	}
}

// tell tells the user that the stream may have a hole after its last event.
// again: it is not the beginning.
func (s *stream[E]) tell(again bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.wanted.Load() || s.f.closed.Load() {
		return
	}
	last := s.last.Load()
	if s.fresh.Load() || s.lanes != nil && !s.f.kind.Newest { // the lanes count apart
		last = none
	}
	if again {
		s.f.gaps.Add(1)
		s.f.log.Warn(journal.Gap, journal.Stream, s.name, "after", last, "next", "unknown")
	}
	s.f.gap(market.Gap{Symbol: s.symbol, After: last})
}

// detach takes a copy away. It returns true if the stream may have a hole
// that nobody has noticed: the copy may have been dead before it was found out,
// and if another one was opened in the meantime, not all there was has come
// over either of them.
func (s *stream[E]) detach(l *link[E]) (hole bool) {
	s.copies.Lock()
	defer s.copies.Unlock()
	was := len(s.copies.links)
	s.copies.links = slices.DeleteFunc(s.copies.links, func(x *link[E]) bool { return x == l })
	if len(s.copies.links) == was || !l.live {
		return false
	}
	s.copies.blind = true
	covered := false
	for _, x := range s.copies.links {
		if x.live {
			s.copies.blind = false
			covered = covered || !x.since.After(l.since) || l.pace.Settled(x.since)
			if l.whole.Before(x.whole) && l.pace.Settled(x.whole) {
				x.whole = l.whole
			}
		}
	}
	return !s.copies.blind && !covered
}

// unbroken reports whether the copies together have brought everything that the
// exchange has sent between two moments. It is not sure of what it cannot prove:
// a copy counts from when it was confirmed to when it was last heard to be up to
// date. heard: only if it has brought anything at all, since the exchange may have
// confirmed a subscription and forgotten it.
func (s *stream[E]) unbroken(from, to time.Time, heard bool) bool {
	s.copies.Lock()
	defer s.copies.Unlock()
	for known := from; ; {
		next := known
		for _, l := range s.copies.links {
			if !l.live || heard && !l.heard.Load() || l.whole.After(known) {
				continue
			}
			if l.pace.Settled(to) {
				return true
			}
			for _, x := range s.copies.links { // it may hand over to one that has begun later
				if x.live && (!heard || x.heard.Load()) && x.whole.After(next) && l.pace.Settled(x.whole) {
					next = x.whole
				}
			}
		}
		if !next.After(known) {
			return false
		}
		known = next
	}
}

// alive reports whether a copy works at a place, or anywhere if p is nil.
func (s *stream[E]) alive(p *place[E]) bool {
	s.copies.Lock()
	defer s.copies.Unlock()
	return slices.ContainsFunc(s.copies.links, func(l *link[E]) bool { return l.live && (p == nil || l.place == p) })
}

// renew makes the stream start from nothing, as if it had never been.
func (s *stream[E]) renew() {
	s.copies.Lock()
	s.copies.blind, s.copies.begun = true, false
	s.copies.Unlock()
	s.fresh.Store(true)
	s.wanted.Store(true)
}
