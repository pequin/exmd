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
	"slices"
	"time"

	"github.com/pequin/exmd/internal/conductor"
	"github.com/pequin/exmd/internal/journal"
)

const (
	busyFor = 10  // seconds that a stream or a socket is too busy until something is done
	lateFor = 3   // seconds that a socket is behind until something is done
	idleFor = 600 // seconds until a socket that carries little is given up
	fewLoad = 0.15
	roomFor = 0.7 // the share of the plan up to which a socket takes streams of others

	stay      = 10 * time.Minute // a copy that has moved stays where it is
	otherStay = time.Minute      // and so does the other copy for a while, if there is a need
	otherRest = apart            // and if there is none

	moveIn   = 30 * time.Second // until the new copy works
	finishIn = 10 * time.Second // until the old one has brought the rest
	maxRetry = 30 * time.Second
)

// move takes one copy of one stream to another socket: it adds a copy there and
// takes the old one away when all has come over it that the new one has not
// got. If anything goes wrong before, the old copy is still there.
type move[E any] struct {
	from, to *place[E]
	why      string
	begin    time.Time
	alive    time.Time // since when the new copy works
	done     func()    // tells the conductor
}

// balance asks for the right to move if there is something to move. What it
// is, is found out again when the right is given, since that may take long.
func (f *Feed[E]) balance(now time.Time) {
	if f.failed != nil {
		if p := f.failed; p != p.stream.seats[p.socket.side].place {
			f.failed = nil
		} else if f.busy(p) == "" && !f.lazy(p) {
			f.log.Info(journal.Dropped, journal.Stream, p.stream.name, "attempts", p.stream.seats[p.socket.side].attempts)
			p.stream.seats[p.socket.side].attempts = 0
			f.failed = nil
		}
	}
	if f.move != nil {
		return
	}
	for i, p := range []conductor.Priority{conductor.Relieve, conductor.Settle} {
		if f.asked[i] {
			continue
		}
		if from, _, _ := f.choose(p, now); from == nil {
			continue
		}
		f.asked[i] = true
		f.cfg.Member.Ask(p, func(done func()) {
			if !f.post(func() { f.asked[i] = false; f.start(p, done) }) {
				done()
			}
		})
	}
}

// busy tells why a copy should have a socket of its own, or its socket fewer
// streams, if so.
func (f *Feed[E]) busy(p *place[E]) string {
	s := p.socket
	switch {
	case len(s.places) < 2:
		return ""
	case p.hot >= busyFor:
		return "busy"
	case s.full >= busyFor:
		return "socket full"
	case s.late >= lateFor && !f.narrow:
		return "behind"
	default:
		return ""
	}
}

// lazy reports whether a copy is on a socket that is not worth it, and there is
// room on a better one.
func (f *Feed[E]) lazy(p *place[E]) bool {
	return p.socket.idle >= idleFor && !p.stream.seats[p.socket.side].refused && f.better(p) != nil
}

// better finds the socket that a lazy copy could go to: the fullest one with
// room.
func (f *Feed[E]) better(p *place[E]) *socket[E] {
	var best *socket[E]
	for _, s := range f.sockets {
		if s == p.socket || s.side != p.socket.side || s.own || len(s.places) >= min(s.most, f.most) || s.load+p.load > f.budget*roomFor ||
			!slices.ContainsFunc(s.open, func(l *line[E]) bool { return l.ready }) {
			continue
		}
		// Two sockets that are both idle do not swap their streams.
		if !p.socket.own && cmp.Or(cmp.Compare(len(s.places), len(p.socket.places)), cmp.Compare(p.socket.number, s.number)) <= 0 {
			continue
		}
		if best == nil || len(s.places) > len(best.places) {
			best = s
		}
	}
	return best
}

// choose finds the busiest copy that should move and may.
func (f *Feed[E]) choose(p conductor.Priority, now time.Time) (from *place[E], to *socket[E], why string) {
	other := otherRest
	if p == conductor.Relieve {
		other = otherStay
	}
	for _, s := range f.sockets {
		for _, x := range s.places {
			seat := &x.stream.seats[s.side]
			if from != nil && x.load <= from.load || seat.place != x || now.Before(seat.retry) ||
				!seat.moved.IsZero() && now.Sub(seat.moved) < stay ||
				!x.stream.seats[1-s.side].moved.IsZero() && now.Sub(x.stream.seats[1-s.side].moved) < other {
				continue
			}
			reason := ""
			if p == conductor.Relieve {
				reason = f.busy(x)
			} else if f.lazy(x) {
				reason = "quiet"
			}
			if reason != "" && x.stream.alive(x) {
				from, why = x, reason
			}
		}
	}
	if from != nil && p == conductor.Settle {
		to = f.better(from)
	}
	return from, to, why
}

// start: the conductor lets us move something.
func (f *Feed[E]) start(p conductor.Priority, done func()) {
	now := time.Now()
	from, to, why := f.choose(p, now)
	if from == nil || f.move != nil || f.closed.Load() {
		done()
		return
	}
	if to == nil {
		to = f.open(from.socket.side, true)
		// The permit of the move is enough for its connection.
		to.granted.Store(true)
	}
	m := &move[E]{from: from, to: to.put(from.stream), why: why, begin: now, done: done}
	f.move = m
	to.bring([]*place[E]{m.to})
}

var (
	errNoConnection = errors.New("feed: no connection in time")
	errNoAnswer     = errors.New("feed: no subscription in time")
)

// step takes the move further.
func (f *Feed[E]) step(now time.Time) {
	m := f.move
	if m == nil {
		return
	}
	if !m.from.stream.alive(m.to) {
		m.alive = time.Time{} // it has not come yet, or has gone again
		if now.Sub(m.begin) >= moveIn {
			if len(m.to.socket.open) == 0 {
				f.fail(errNoConnection)
			} else {
				f.fail(errNoAnswer)
			}
		}
		return
	}
	if m.alive.IsZero() {
		m.alive = now
	}
	if now.Sub(m.alive) < finishIn && slices.ContainsFunc(m.from.socket.open, func(l *line[E]) bool { return !l.conn.Settled(m.alive) }) {
		return
	}

	seat := &m.from.stream.seats[m.from.socket.side]
	seat.place, seat.moved = m.to, now
	f.log.Info(journal.Moved, journal.Stream, m.from.stream.name, "why", m.why, "from", m.from.socket.number, "to", m.to.socket.number,
		"load", int(m.from.load), "took", now.Sub(m.begin), "attempt", seat.attempts+1)
	seat.attempts, seat.retry = 0, time.Time{}
	m.from.socket.take(m.from)
	f.finish()
}

// fail leaves the stream where it was, to be tried again later.
func (f *Feed[E]) fail(err error) {
	m := f.move
	seat := &m.from.stream.seats[m.from.socket.side]
	pause := min(time.Second<<min(seat.attempts, 10), maxRetry)
	seat.attempts++
	seat.retry = time.Now().Add(pause)
	f.failed = m.from
	f.log.Warn(journal.NotMoved, journal.Stream, m.from.stream.name, journal.Reason, err.Error(), "why", m.why, "from", m.from.socket.number,
		"to", m.to.socket.number, "took", time.Since(m.begin), "attempt", seat.attempts, "again", pause)
	f.abandon()
}

// abandon gives the move up, since it has failed or lost its sense.
func (f *Feed[E]) abandon() {
	m := f.move
	m.to.socket.take(m.to)
	f.finish()
}

func (f *Feed[E]) finish() {
	m := f.move
	f.move = nil
	m.to.socket.granted.Store(false)
	f.sweep()
	m.done()
}
