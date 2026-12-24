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
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/session"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/conductor"
	"github.com/pequin/exmd/internal/journal"
)

const (
	subscribe   = "SUBSCRIBE"
	unsubscribe = "UNSUBSCRIBE"
	list        = "LIST_SUBSCRIPTIONS"
)

// socket is a connection that always is there, a session, and the streams it
// carries. It is the owner of the session.
type socket[E any] struct {
	f       *Feed[E]
	session *session.Session
	side    int

	granted atomic.Bool                  // it is opened for a move, which has the permit
	carries atomic.Pointer[[]*stream[E]] // for the permit

	// Of the owner of the session, whose calls come one by one.
	lines map[*session.Conn]*line[E]
	parser[E]

	shelf[E] // of the dispatcher
}

// line is one connection of a socket. There are two while it is replaced.
type line[E any] struct {
	socket  *socket[E]
	conn    *session.Conn
	traffic *conductor.Connection
	bytes   atomic.Int64
	table   atomic.Pointer[map[string]*link[E]] // by the name of the stream; the dispatcher makes a new one for every change

	mu      sync.Mutex
	gone    bool
	pending map[int64]*request[E] // that have no answer yet

	// Of the dispatcher.
	opened, due, listed time.Time
	ready               bool
}

// request is a message of ours to the exchange.
type request[E any] struct {
	method string
	links  []*link[E] // of subscribe
	at     time.Time
}

// Opened, Message and Closed are for the session.

func (s *socket[E]) Opened(c *session.Conn) {
	l := &line[E]{socket: s, conn: c, traffic: s.f.cfg.Member.Connection(), pending: map[int64]*request[E]{}, opened: time.Now()}
	l.table.Store(&map[string]*link[E]{})
	s.lines[c] = l
	s.f.post(func() { s.f.opened(l) })
}

func (s *socket[E]) Closed(c *session.Conn, err error) {
	l := s.lines[c]
	delete(s.lines, c)
	l.mu.Lock()
	l.gone = true
	table := *l.table.Load()
	l.mu.Unlock()
	for _, k := range table {
		if k.stream.detach(k) && s.f.kind.Silent {
			k.stream.tell(true)
		}
	}
	l.traffic.Close()
	s.f.post(func() { s.f.lost(l, err) })
}

func (s *socket[E]) Message(c *session.Conn, msg []byte) {
	l := s.lines[c]
	l.bytes.Add(int64(len(msg)))
	name, data, ok := wire.Event(msg)
	if !ok {
		m, err := s.r.Message(msg)
		switch {
		case err != nil:
			s.bad("", msg, err)
			return
		case m.Answer:
			s.answer(l, &m)
			return
		}
		name, data = m.Stream, m.Data
	}
	k := (*l.table.Load())[string(name)]
	if k == nil {
		// The tail of a stream that has gone from here, or a word about the
		// connection itself.
		if bytes.Contains(msg, []byte(`"serverShutdown"`)) {
			c.Replace("serverShutdown")
		}
		return
	}
	k.place.bytes.Add(int64(len(msg)))
	if !k.heard.Load() {
		k.heard.Store(true)
	}
	x := k.stream
	if n, ok := s.f.kind.Key(data); ok && x.repeated(n) {
		s.f.repeats.Add(1)
		return
	}
	err := s.read(&s.f.kind, x.symbol, data)
	if err != nil && ok {
		// There may be something new in the envelope after the data.
		if m, wrong := s.r.Message(msg); wrong == nil && len(m.Data) != len(data) {
			data = m.Data
			err = s.read(&s.f.kind, x.symbol, data)
		}
	}
	if err != nil {
		s.bad(x.name, msg, err)
		return
	}
	x.take(k, s.f.kind.Order(&s.e), &s.e, data)
}

func (s *socket[E]) bad(stream string, msg []byte, err error) {
	s.f.log.Error(journal.BadFormat, journal.Stream, stream, journal.Err, err, journal.Text, string(msg[:min(len(msg), 500)]))
}

// answer takes the answer to a request.
func (s *socket[E]) answer(l *line[E], m *wire.Message) {
	l.mu.Lock()
	q := l.pending[m.ID]
	delete(l.pending, m.ID)
	l.mu.Unlock()
	if m.Err != nil {
		method := "unknown"
		if q != nil {
			method = q.method
		}
		s.f.log.Warn(journal.Refused, journal.Call, method, journal.Code, m.Err.Code, journal.Text, m.Err.Msg)
	}
	switch {
	case q == nil:
	case q.method == subscribe && m.Err != nil:
		many := strings.Contains(strings.ToLower(m.Err.Msg), "too many")
		s.f.post(func() { s.f.refused(l, q, many) })
	case q.method == subscribe:
		for _, k := range q.links {
			k.stream.confirm(k)
		}
		s.f.post(func() { s.f.settled(l) })
	case q.method == list && m.Err == nil:
		names := map[string]bool{}
		s.r.Reset(m.Result)
		for range s.r.Array() {
			names[string(s.r.Text())] = true
		}
		if err := s.r.End(); err != nil {
			s.bad("", m.Result, err)
			return
		}
		s.f.post(func() { s.f.compare(l, q, names) })
	}
}

// permit waits until the socket may connect: at once if a stream of it has no
// copy, else until the limit of the exchange has room and then in the turn of the
// conductor. While it waits, the other copy may break, and then there is no
// waiting any more.
//
// The limit comes first because it may take minutes, and meanwhile the conductor
// would let nobody else begin.
func (s *socket[E]) permit(ctx context.Context, replacing bool) (func(), error) {
	const look = 250 * time.Millisecond
	set, host := s.f.cfg.Set, s.f.cfg.Host // both addresses have one limit
	for {
		if s.granted.Load() || s.needed() {
			return func() {}, nil
		}
		if !set.Room(host) {
			select {
			case <-time.After(look):
				continue
			case <-ctx.Done():
				return func() {}, ctx.Err()
			}
		}
		done, err := s.turn(ctx, replacing)
		if err != nil || set.Room(host) {
			return done, err
		}
		done() // others have been faster
	}
}

// turn waits for the turn of the conductor, or until the socket is needed.
func (s *socket[E]) turn(ctx context.Context, replacing bool) (func(), error) {
	const (
		waiting = iota
		granted
		gone
	)
	var state atomic.Int32
	given := make(chan func(), 1)
	p := conductor.Restore
	if replacing {
		p = conductor.Replace
	}
	cancel := s.f.cfg.Member.Ask(p, func(done func()) {
		if !state.CompareAndSwap(waiting, granted) {
			done()
			return
		}
		given <- done
	})
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		var err error
		select {
		case done := <-given:
			return done, nil
		case <-ctx.Done():
			err = ctx.Err()
		case <-tick.C:
			if !s.needed() {
				continue
			}
		}
		cancel()
		if !state.CompareAndSwap(waiting, gone) {
			return <-given, nil
		}
		return func() {}, err
	}
}

// needed reports whether a stream of the socket has no copy anywhere.
func (s *socket[E]) needed() bool {
	return slices.ContainsFunc(*s.carries.Load(), func(x *stream[E]) bool { return !x.alive(nil) })
}

// later reports whether the connections of others go first when there is a limit
// to wait for. If the network was gone, all copies of all streams are to be
// opened anew, more than the exchange lets us open in five minutes: first
// one of every stream, and only then the second ones.
func (s *socket[E]) later() bool { return s.side == 1 || !s.needed() }

var errRefused = errors.New("feed: the exchange has refused the subscription")

// request sends a message and waits for the answer in l.pending. It returns false
// if the connection has gone.
func (l *line[E]) request(method string, links []*link[E], names []string) {
	f := l.socket.f
	f.id++
	id := f.id
	var params any
	if names != nil {
		params = names
	}
	msg, err := wire.Request(id, method, params)
	if err != nil { // names are strings
		return
	}
	l.mu.Lock()
	if !l.gone {
		l.pending[id] = &request[E]{method, links, time.Now()}
	}
	l.mu.Unlock()
	l.conn.Send(msg)
}

// inPieces splits names so that no message is longer than the exchange takes.
func (f *Feed[E]) inPieces(names []string, send func(from, to int)) {
	const around = 80 // bytes of a message besides the names
	from, size := 0, around
	for i, name := range names {
		if n := len(name) + 3; size+n > f.limits.Request && i > from {
			send(from, i)
			from, size = i, around+n
		} else {
			size += n
		}
	}
	if from < len(names) {
		send(from, len(names))
	}
}

// subscribe adds streams to the connection.
func (l *line[E]) subscribe(places []*place[E]) {
	links := make([]*link[E], len(places))
	names := make([]string, len(places))
	l.mu.Lock()
	if l.gone {
		l.mu.Unlock()
		return
	}
	table := maps.Clone(*l.table.Load())
	for i, p := range places {
		k := &link[E]{stream: p.stream, place: p, pace: l.conn}
		if old := table[p.stream.name]; old != nil {
			old.stream.detach(old)
		}
		p.stream.attach(k)
		links[i], names[i] = k, p.stream.name
		table[p.stream.name] = k
	}
	l.table.Store(&table)
	l.mu.Unlock()
	l.socket.f.inPieces(names, func(from, to int) { l.request(subscribe, links[from:to], names[from:to]) })
}

// unsubscribe takes streams away. What still comes of them is not in the table
// any more.
func (l *line[E]) unsubscribe(places []*place[E]) {
	f := l.socket.f
	var names []string
	l.mu.Lock()
	table := maps.Clone(*l.table.Load())
	for _, p := range places {
		if k := table[p.stream.name]; k != nil {
			delete(table, p.stream.name)
			if k.stream.detach(k) && f.kind.Silent {
				f.work.Go(func() { k.stream.tell(true) }) // it waits for the user
			}
			names = append(names, p.stream.name)
		}
	}
	l.table.Store(&table)
	gone := l.gone
	l.mu.Unlock()
	if !gone {
		f.inPieces(names, func(from, to int) { l.request(unsubscribe, nil, names[from:to]) })
	}
}

// waits returns the subscriptions that have no answer, and since when.
func (l *line[E]) waits() (n int, since time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, q := range l.pending {
		if q.method == subscribe {
			if n++; since.IsZero() || q.at.Before(since) {
				since = q.at
			}
		}
	}
	return n, since
}
