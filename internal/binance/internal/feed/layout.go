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
	"cmp"
	"errors"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pequin/wscl"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/session"
	"github.com/pequin/exmd/internal/conductor"
	"github.com/pequin/exmd/internal/journal"
)

// All in this file and in move.go belongs to the dispatcher.

const (
	// secondAfter is how long after the first copy the second one is opened, so
	// that a start is not twice the load, and the two copies live by different
	// clocks.
	secondAfter = 3 * time.Minute

	// Two copies of a stream are not replaced within apart of each other.
	apart = time.Hour

	listEvery = 10 * time.Minute // how often the exchange is asked for its list of our subscriptions
	unheard   = 30 * time.Second // a request to subscribe that has no answer for so long, is lost

	badFor     = 10 * time.Minute // until a stream that the exchange refuses is tried again
	fewerFor   = 24 * time.Hour   // how long a lower limit of streams is believed in
	singleFor  = 10 * time.Minute // since the machine was short of something last, until the second copies come back
	breakAgain = time.Minute      // two breaks within it are the fault of the socket
	muteFor    = 30               // seconds in which only the other copy brings something, until something is done
	forgetIn   = 10 * time.Minute // after a stream was removed; no event of it is on its way any more
)

// place is a stream on a socket.
type place[E any] struct {
	stream *stream[E]
	socket *socket[E]
	bytes  atomic.Int64 // that have come since it was looked at last

	load float64 // bytes a second, over the last ten seconds or so
	hot  int     // for how many seconds it has been too much for a shared socket
	rate float64 // bytes in the last second
	mute int     // in how many seconds the other copy has brought something since this one has
}

// seat is one of the two copies of a stream: where it is, or when it is to be.
type seat[E any] struct {
	place *place[E]
	due   time.Time

	refused  bool // by the exchange: it needs a socket for itself
	moved    time.Time
	retry    time.Time // when to try again to move it
	attempts int       // to move it, that have failed
}

// shelf is what the dispatcher knows of a socket.
type shelf[E any] struct {
	number int
	places []*place[E]
	open   []*line[E]
	own    bool // for one busy stream
	most   int  // how many streams it may have
	born   bool // it has been connected
	dead   bool
	breaks []time.Time
	ended  time.Time // when its connection was given up for its age

	load float64
	late int // for how many seconds in a row it has been behind,
	full int // carried more than it is planned for,
	idle int // or next to nothing
}

// board is the layout.
type board[E any] struct {
	streams map[string]*stream[E] // by symbol; those that have been removed stay for a while
	sockets []*socket[E]
	budget  float64 // bytes a second for a socket
	most    int     // streams on a socket
	fewer   time.Time
	id      int64 // of the last request
	number  int   // of the last socket

	second time.Time // when the loads were looked at last
	narrow bool      // so many sockets are behind that it is not their fault
	single bool      // no second copies: the machine is short of something
	tight  time.Time // when it was last

	move   *move[E]
	asked  [2]bool // the conductor, to relieve and to settle
	failed *place[E]
}

func (b *board[E]) init(kind *Kind[E], limits *pool.Socket) {
	b.streams = map[string]*stream[E]{}
	b.budget = limits.Load
	b.most = min(kind.PerSocket, limits.Streams)
	b.second = time.Now()
}

func (f *Feed[E]) add(streams []Stream) {
	now := time.Now()
	for _, n := range streams {
		x := f.streams[n.Symbol]
		if x == nil {
			x = &stream[E]{f: f, symbol: n.Symbol, name: f.kind.StreamOf(n.Symbol), lane: lane[E]{symbol: n.Symbol}}
			x.last.Store(none)
			f.streams[n.Symbol] = x
			f.names.Store(n.Symbol, x)
		} else if x.wanted.Load() {
			continue
		}
		x.renew()
		x.load = n.Load
		x.seats = [2]seat[E]{{due: now}, {due: now.Add(secondAfter)}}
	}
	f.fill(now)
}

func (f *Feed[E]) remove(symbols []string) {
	for _, symbol := range symbols {
		x := f.streams[symbol]
		if x == nil || !x.wanted.Load() {
			continue
		}
		x.wanted.Store(false)
		x.removed = time.Now()
		if f.move != nil && f.move.from.stream == x {
			f.abandon()
		}
		for i := range x.seats {
			if p := x.seats[i].place; p != nil {
				p.socket.take(p)
			}
			x.seats[i] = seat[E]{}
		}
	}
	f.sweep()
}

// forget lets go of the streams that have been removed: hundreds of options
// expire every day. It does so only when nothing of them can be on its way, so
// that one that is added again never has two events at a time.
func (f *Feed[E]) forget(now time.Time) {
	for symbol, x := range f.streams {
		if !x.wanted.Load() && now.Sub(x.removed) >= forgetIn {
			delete(f.streams, symbol)
			f.names.Delete(symbol)
		}
	}
}

// fill finds a socket for every copy that has none and is due.
func (f *Feed[E]) fill(now time.Time) {
	for side := range 2 {
		if side == 1 && f.single {
			continue
		}
		var homeless []*stream[E]
		for _, x := range f.streams {
			if s := &x.seats[side]; x.wanted.Load() && s.place == nil && !now.Before(s.due) {
				homeless = append(homeless, x)
			}
		}
		if len(homeless) == 0 {
			continue
		}
		slices.SortFunc(homeless, func(a, b *stream[E]) int {
			return cmp.Or(cmp.Compare(b.load, a.load), strings.Compare(a.name, b.name))
		})
		news := map[*socket[E]][]*place[E]{}
		for _, x := range homeless {
			s := &x.seats[side]
			alone := s.refused || x.load > f.budget/2
			var to *socket[E]
			if !alone {
				to = f.room(side, x.load, 1, nil)
			}
			if to == nil {
				to = f.open(side, alone)
			}
			s.place = to.put(x)
			news[to] = append(news[to], s.place)
		}
		for _, s := range f.sockets {
			if places := news[s]; places != nil {
				s.bring(places)
			}
		}
	}
}

// room finds a shared socket that can take one more stream and stays within
// the share of the plan.
func (f *Feed[E]) room(side int, load, share float64, not *socket[E]) *socket[E] {
	i := slices.IndexFunc(f.sockets, func(s *socket[E]) bool {
		return s != not && s.side == side && !s.own && len(s.places) < min(s.most, f.most) && s.load+load <= f.budget*share
	})
	if i < 0 {
		return nil
	}
	return f.sockets[i]
}

// open makes a socket. It connects when it gets the first streams.
func (f *Feed[E]) open(side int, own bool) *socket[E] {
	f.number++
	s := &socket[E]{f: f, side: side, lines: map[*session.Conn]*line[E]{}}
	s.shelf = shelf[E]{number: f.number, own: own, most: f.most}
	f.sockets = append(f.sockets, s)
	return s
}

// put adds a stream to the list of a socket; bring makes it so.
func (s *socket[E]) put(x *stream[E]) *place[E] {
	p := &place[E]{stream: x, socket: s, load: x.load}
	s.places = append(s.places, p)
	s.load += p.load
	return p
}

func (s *socket[E]) bring(places []*place[E]) {
	s.recount()
	if s.session == nil {
		f := s.f
		cfg := session.Config{Host: f.cfg.Host, URL: f.cfg.URL, Other: f.cfg.Second, Set: f.cfg.Set, Log: f.cfg.Log, Options: f.cfg.Options, Permit: s.permit, Later: s.later}
		if s.side == 1 && f.cfg.Second.URL != "" {
			cfg.Host, cfg.URL, cfg.Other = f.cfg.Second.Host, f.cfg.Second.URL, session.Address{Host: f.cfg.Host, URL: f.cfg.URL}
		}
		s.session = session.Open(cfg, s)
		return
	}
	for _, l := range s.open {
		l.subscribe(places)
	}
}

// take takes streams off a socket. Sockets that have become empty are closed
// by sweep.
func (s *socket[E]) take(places ...*place[E]) {
	s.places = slices.DeleteFunc(s.places, func(p *place[E]) bool {
		if !slices.Contains(places, p) {
			return false
		}
		s.load -= p.load
		return true
	})
	s.recount()
	for _, l := range s.open {
		l.unsubscribe(places)
	}
}

func (s *socket[E]) recount() {
	carries := make([]*stream[E], len(s.places))
	for i, p := range s.places {
		carries[i] = p.stream
	}
	s.carries.Store(&carries)
}

// sweep closes the sockets that carry nothing.
func (f *Feed[E]) sweep() {
	f.sockets = slices.DeleteFunc(f.sockets, func(s *socket[E]) bool {
		if len(s.places) > 0 {
			return false
		}
		s.dead = true
		if s.session != nil {
			f.work.Go(s.session.Close)
		}
		return true
	})
}

// vacate leaves copies without a place, for fill to find them another one.
func (f *Feed[E]) vacate(s *socket[E], places []*place[E], due time.Time) {
	if f.move != nil && slices.ContainsFunc(places, func(p *place[E]) bool { return p == f.move.from || p == f.move.to }) {
		f.abandon()
	}
	s.take(places...)
	for _, p := range places {
		if seat := &p.stream.seats[s.side]; seat.place == p {
			seat.place, seat.due = nil, due
		}
	}
	f.sweep()
}

// opened: a socket has a new connection.
func (f *Feed[E]) opened(l *line[E]) {
	s := l.socket
	if s.dead {
		return
	}
	s.open = append(s.open, l)
	day := f.limits.Lifetime
	life := day*20/24 + rand.N(day*5/48)
	if s.side == 1 && !s.born {
		// So the copies are half a life apart from now on.
		life = day*10/24 + rand.N(day*2/24)
	}
	s.born = true
	l.due = l.opened.Add(life)
	l.listed = time.Now().Add(-rand.N(listEvery))
	l.subscribe(s.places)
	f.settled(l)
}

// settled: a request to subscribe is over. If it was the last one, the
// connection is ready.
func (f *Feed[E]) settled(l *line[E]) {
	if n, _ := l.waits(); n == 0 && !l.ready {
		l.ready = true
		l.conn.Ready()
	}
}

// lost: a connection has ended. The session opens another one, unless the
// socket is at fault.
func (f *Feed[E]) lost(l *line[E], err error) {
	s := l.socket
	s.open = slices.DeleteFunc(s.open, func(x *line[E]) bool { return x == l })
	if s.dead || err == session.ErrReplaced || err == session.ErrClosed {
		return
	}
	now := time.Now()
	recent := func(s *socket[E]) int {
		s.breaks = slices.DeleteFunc(s.breaks, func(t time.Time) bool { return now.Sub(t) > breakAgain })
		return len(s.breaks)
	}
	s.breaks = append(s.breaks, now)
	if recent(s) < 2 || len(s.places) < 2 {
		return
	}
	// A break that blames us, before the connection has got ready, is about what
	// we have asked for. Any other may be the network.
	blame := false
	if e, ok := errors.AsType[*wscl.CloseError](err); ok && !l.ready {
		blame = e.Code == wscl.ClosePolicyViolation || e.Code == wscl.CloseMessageTooBig
	}
	broken := 0
	for _, s := range f.sockets {
		if recent(s) > 0 {
			broken++
		}
	}
	if !blame && broken > 1 && broken*3 > len(f.sockets) {
		return
	}
	s.breaks = nil
	places := slices.SortedFunc(slices.Values(s.places), func(a, b *place[E]) int { return cmp.Compare(b.load, a.load) })
	var half []*place[E]
	for i, p := range places {
		if i%2 == 1 {
			half = append(half, p)
		}
	}
	s.most = len(places) - len(half)
	f.log.Warn(journal.Split, journal.Reason, "breaks", "socket", s.number, "streams", len(places), "stay", s.most, journal.Err, err)
	f.vacate(s, half, now)
	f.fill(now)
}

// refused: the exchange does not take the streams of a request. many: it says
// that there are too many of them.
func (f *Feed[E]) refused(l *line[E], q *request[E], many bool) {
	s := l.socket
	links := slices.DeleteFunc(slices.Clone(q.links), func(k *link[E]) bool { return !slices.Contains(s.places, k.place) })
	if s.dead || len(links) == 0 {
		f.settled(l)
		return
	}
	if len(links) > 1 && !many {
		// Find out which of them it is.
		half := len(links) / 2
		for _, part := range [][]*link[E]{links[:half], links[half:]} {
			l.request(subscribe, part, namesOf(part))
		}
		return
	}

	now := time.Now()
	places := make([]*place[E], len(links))
	for i, k := range links {
		places[i] = k.place
	}
	if f.move != nil && slices.Contains(places, f.move.to) {
		f.fail(errRefused)
		return
	}
	due := now
	if many {
		works := len(s.places) - len(places)
		s.most = max(1, works, len(places)/2)
		if works > 0 {
			s.most = works
		}
		f.most, f.fewer = min(f.most, s.most), now
		f.log.Warn(journal.Split, journal.Reason, "too many", "socket", s.number, "streams", len(s.places), "stay", s.most)
		if works == 0 { // not even one request has gone through
			places = places[s.most:]
		}
	} else if seat := &places[0].stream.seats[s.side]; !seat.refused {
		seat.refused = true // is it the stream, or the socket?
	} else {
		due = now.Add(badFor)
	}
	f.vacate(s, places, due)
	if many && len(links) > len(places) {
		rest := links[:len(links)-len(places)]
		l.request(subscribe, rest, namesOf(rest))
	}
	f.settled(l)
	f.fill(now)
}

func namesOf[E any](links []*link[E]) []string {
	names := make([]string, len(links))
	for i, k := range links {
		names[i] = k.stream.name
	}
	return names
}

// compare compares the list of our subscriptions that the exchange has with
// what it has confirmed.
func (f *Feed[E]) compare(l *line[E], q *request[E], names map[string]bool) {
	if l.socket.dead {
		return
	}
	var missing []*link[E]
	table := *l.table.Load()
	for name, k := range table {
		k.stream.copies.Lock()
		if k.live && k.since.Before(q.at) && !names[name] {
			missing = append(missing, k)
		}
		k.stream.copies.Unlock()
	}
	if len(missing) > 0 {
		f.log.Warn(journal.Resent, "socket", l.socket.number, "missing", len(missing), "first", missing[0].stream.name)
		all := namesOf(missing)
		f.inPieces(all, func(from, to int) { l.request(subscribe, missing[from:to], all[from:to]) })
	}
	var extra []string
	for name := range names {
		if table[name] == nil {
			extra = append(extra, name)
		}
	}
	f.inPieces(extra, func(from, to int) { l.request(unsubscribe, nil, extra[from:to]) })
}

// tick is called four times a second.
func (f *Feed[E]) tick(now time.Time) {
	f.step(now)
	if now.Sub(f.second) < time.Second {
		return
	}
	f.measure(now)
	if f.most < f.kind.PerSocket && now.Sub(f.fewer) >= fewerFor {
		f.most = min(f.kind.PerSocket, f.limits.Streams)
	}
	f.forget(now)
	f.spare(now)
	f.fill(now)
	for _, s := range f.sockets {
		f.watch(s, now)
	}
	f.balance(now)
}

// measure measures the load.
func (f *Feed[E]) measure(now time.Time) {
	d := now.Sub(f.second).Seconds()
	f.second = now
	late := 0
	count := func(n *int, yes bool) {
		if *n++; !yes {
			*n = 0
		}
	}
	for _, s := range f.sockets {
		// While there are two connections, everything comes twice.
		steady := len(s.open) == 1 && s.open[0].ready
		s.load = 0
		for _, p := range s.places {
			if p.rate = float64(p.bytes.Swap(0)) / d; steady {
				p.load += (p.rate - p.load) * 0.1
			}
			p.stream.load = p.load
			s.load += p.load
			count(&p.hot, p.load > f.budget/2)
		}
		var behind time.Duration
		for _, l := range s.open {
			b := l.conn.Behind()
			l.traffic.Report(float64(l.bytes.Swap(0))/d, b)
			if l.ready {
				behind = b
			}
		}
		count(&s.late, behind >= conductor.Behind)
		count(&s.full, s.load > f.budget)
		count(&s.idle, steady && s.load < f.budget*fewLoad && (s.own || float64(len(s.places)) <= float64(min(s.most, f.most))*fewLoad))
		if s.late > 0 {
			late++
		}
		if s.own && s.idle >= idleFor && f.better(s.places[0]) == nil && !s.places[0].stream.seats[s.side].refused {
			s.own = false // from now on it is the shared one
		}
	}
	f.narrow = late > 1 && late*3 > len(f.sockets)
	for _, s := range f.sockets {
		f.listen(s, now)
	}
}

// listen finds the streams of which one copy brings nothing, though the exchange
// has confirmed it, and the other does. Either the exchange has lost the
// subscription, which its list will show, or the address does not have the
// stream, or not now. Then the socket goes to the other address.
func (f *Feed[E]) listen(s *socket[E], now time.Time) {
	ask := false
	steady := len(s.open) == 1 && s.open[0].ready
	for _, p := range s.places {
		other := p.stream.seats[1-s.side].place
		switch {
		case p.rate > 0 || !steady:
			p.mute = 0
		case other != nil && other.rate > 0:
			p.mute++
			ask = ask || p.mute == muteFor
		}
		if p.mute >= 2*muteFor {
			f.log.Warn(journal.Mute, journal.Stream, p.stream.name, "socket", s.number, "streams", len(s.places))
			for _, p := range s.places {
				p.mute = 0
			}
			s.open[0].conn.Elsewhere("mute")
			return
		}
	}
	if ask {
		s.open[0].listed = now
		s.open[0].request(list, nil, nil)
	}
}

// watch looks after the connections of a socket.
func (f *Feed[E]) watch(s *socket[E], now time.Time) {
	for _, l := range s.open {
		if !l.ready {
			continue // the session watches it
		}
		if n, since := l.waits(); n > 0 && now.Sub(since) >= unheard {
			l.conn.Replace("no answer")
		}
		if now.Sub(l.listed) >= listEvery {
			l.listed = now
			l.request(list, nil, nil)
		}
		if len(s.open) > 1 {
			continue
		}
		age := now.Sub(l.opened)
		if now.After(l.due) && (age >= f.limits.Lifetime*89/96 || f.settledDown(s, now)) {
			s.ended = now
			l.conn.Replace("lifetime")
		}
		if s.late >= 10 && len(s.places) == 1 && !f.narrow && age >= stay {
			l.conn.Replace("behind")
		}
	}
}

// settledDown reports whether the other copies of all streams of a socket have
// been where they are for a while.
func (f *Feed[E]) settledDown(s *socket[E], now time.Time) bool {
	return !slices.ContainsFunc(s.places, func(p *place[E]) bool {
		other := p.stream.seats[1-s.side].place
		return other != nil && (!other.socket.ended.IsZero() && now.Sub(other.socket.ended) < apart || !slices.ContainsFunc(other.socket.open, func(l *line[E]) bool { return l.ready && now.Sub(l.opened) >= apart }))
	})
}

// spare gives up the second copies of prices when the machine is short of
// something, one socket a second, and opens them again when it is not. What is
// missing of prices does not matter: the next one is newer. Second copies of
// anything else stay.
func (f *Feed[E]) spare(now time.Time) {
	if !f.kind.Newest {
		return
	}
	if f.cfg.Member.State() != conductor.Tight {
		if f.single && now.Sub(f.tight) >= singleFor {
			f.single = false
			f.log.Info(journal.Load, "second copies", "open")
		}
		return
	}
	f.tight = now
	if !f.single {
		f.single = true
		f.log.Info(journal.Load, "second copies", "close")
	}
	i := slices.IndexFunc(f.sockets, func(s *socket[E]) bool {
		return s.side == 1 && !slices.ContainsFunc(s.places, func(p *place[E]) bool {
			first := p.stream.seats[0].place
			return first == nil || !p.stream.alive(first)
		})
	})
	if i >= 0 {
		f.vacate(f.sockets[i], slices.Clone(f.sockets[i].places), now)
	}
}

// end closes everything. No letter comes after it.
func (f *Feed[E]) end() {
	if f.move != nil {
		f.move.done()
	}
	for _, s := range f.sockets {
		f.work.Go(s.session.Close)
	}
}
