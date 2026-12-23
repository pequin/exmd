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
)

// carrier is what a stream wants to know of a connection. It is a session.Conn.
type carrier interface {
	Settled(t time.Time) bool
	Behind() time.Duration
}

// stream is one symbol. It makes one stream of all the copies that come over
// several connections: the first copy to bring an event wins, the others are
// dropped by their number. If a copy runs ahead over a hole, its events wait as
// long as another copy may still bring what is missing.
type stream[E any] struct {
	f            *Feed[E]
	symbol, name string // "BTCUSDT", "btcusdt@trade"

	mu      sync.Mutex       // held while an event is given out, so that they go one by one
	last    atomic.Int64     // the number of the last event given out; written under mu
	at      atomic.Int64     // when that was, by Feed.now
	held    []held           // those that wait, in order
	spare   *parser[E]       // for them
	lanes   map[string]int64 // last, of each lane
	waking  bool             // a timer runs for them
	strikes int              // how many times in a row the numbers looked as if they had started anew

	wanted atomic.Bool // it is so between Add and Remove
	fresh  atomic.Bool // forget the past before the next event

	copies struct { // its lock is never held for long
		sync.Mutex
		links []*link[E]
		blind bool // no copy is alive, or none has been yet
		begun bool // one has been
	}

	// Of the dispatcher.
	seats [2]seat[E]
	load  float64 // bytes a second
}

// link is a stream on one connection: one copy.
type link[E any] struct {
	stream *stream[E]
	place  *place[E]
	pace   carrier

	top int64 // the highest number it has brought over a hole; under stream.mu

	live  bool      // the exchange has confirmed the subscription; under copies
	since time.Time // when it has; under copies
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
		s.last.Store(none)
		s.held, s.lanes = nil, nil
	}
	last := s.before(o)
	switch {
	case last != none && o.Last < last+s.f.kind.Apart:
		if !s.anew(by, o, last) {
			s.f.repeats.Add(1)
			return
		}
		s.f.log.Warn(journal.Restarted, journal.Stream, s.name, "last", last, "now", o.First)
		s.held = nil
		if !s.f.kind.Newest {
			s.f.gap(market.Gap{Symbol: s.symbol, After: last, Next: o.First})
		}
		s.give(o, e)
	case s.f.kind.Newest || s.follows(o):
		s.give(o, e)
	default:
		by.top = max(by.top, o.Last)
		i, double := slices.BinarySearchFunc(s.held, o, func(h held, o Order) int { return int(h.order.Last - o.Last) })
		if double {
			s.f.repeats.Add(1)
			return
		}
		s.held = slices.Insert(s.held, i, held{o, time.Now(), bytes.Clone(data)})
		s.f.waited.Add(1)
	}
	s.release()
}

// follows reports whether nothing is missing between the last event and this
// one.
func (s *stream[E]) follows(o Order) bool {
	last := s.last.Load()
	switch {
	case last == none:
		return true
	case o.Prev != 0:
		return o.Prev <= last
	default:
		return o.First <= last+1
	}
}

// before returns the number of the last event in the lane of this one.
func (s *stream[E]) before(o Order) int64 {
	if o.Lane == "" {
		return s.last.Load()
	}
	if n, ok := s.lanes[o.Lane]; ok {
		return n
	}
	return none
}

func (s *stream[E]) give(o Order, e *E) {
	if o.Lane != "" {
		if s.lanes == nil {
			s.lanes = map[string]int64{}
		}
		s.lanes[o.Lane] = o.Last
	}
	s.last.Store(o.Last)
	s.at.Store(s.f.now())
	s.strikes = 0
	if o.Void {
		return
	}
	s.f.events.Add(1)
	s.f.emit(e)
}

// anew reports whether the exchange has started to count anew.
func (s *stream[E]) anew(by *link[E], o Order, last int64) bool {
	if o.Last >= last || s.f.now()-s.at.Load() < int64(idle) || by.pace.Behind() >= time.Second {
		s.strikes = 0
		return false
	}
	s.strikes++
	return s.strikes >= proof
}

// release gives out those of the held events that have nothing to wait for any
// more. s.mu is held.
func (s *stream[E]) release() {
	for len(s.held) > 0 && !s.f.closed.Load() && s.wanted.Load() {
		h := s.held[0]
		last := s.last.Load()
		if h.order.Last > last {
			if !s.follows(h.order) {
				if s.hope(&h) {
					s.wake()
					return
				}
				s.f.gaps.Add(1)
				s.f.log.Warn(journal.Gap, journal.Stream, s.name, "after", last, "next", h.order.First, "waited", time.Since(h.at))
				s.f.gap(market.Gap{Symbol: s.symbol, After: last, Next: h.order.First})
			}
			if s.spare == nil {
				s.spare = &parser[E]{}
			}
			// It has been read once, so there is no error.
			_ = s.spare.read(&s.f.kind, s.symbol, h.data)
			s.give(h.order, &s.spare.e)
		}
		s.held = s.held[1:]
	}
	s.held = nil
}

// hope reports whether a copy may still bring what is missing before h: one
// that has not passed this place, as that has which brought h, and has not
// brought all that was sent to it before h came.
func (s *stream[E]) hope(h *held) bool {
	if time.Since(h.at) >= patience {
		return false
	}
	s.copies.Lock()
	defer s.copies.Unlock()
	return slices.ContainsFunc(s.copies.links, func(l *link[E]) bool {
		return l.top < h.order.First && !l.pace.Settled(h.at)
	})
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
		s.release()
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
	if s.fresh.Load() {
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
		}
	}
	return !s.copies.blind && !covered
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
