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

package wsapi

import (
	"bytes"
	"context"
	"errors"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/session"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/journal"
)

// place is where a request waits for its reply. Everything but done, timer and
// buffer is under Client.mu while id is not 0; after that it belongs to
// whoever holds the place.
type place struct {
	id   int64 // of the request; 0: nothing is expected
	line *line // that the request has gone over

	// done gets one signal for every id that ends with a reply or with the
	// line, at the moment when id becomes 0. It is never closed.
	done  chan struct{}
	timer *time.Timer

	reply  wire.Reply
	result []byte // of the reply; in buffer
	err    error  // the reply cannot be read
	lost   error  // there will be none: why the line has ended
	buffer []byte
}

// line is one connection. It is under Client.mu.
type line struct {
	conn    *session.Conn
	waiting int       // places that wait for a reply over it
	heard   time.Time // when the last reply came
	good    bool      // requests may go over it, or could
	reason  error     // why it has ended

	// While a line takes over from the one before, both are alive. New requests
	// go over the new one; if it ends, over the old one again.
	before *line

	// next is the line that takes over from this one and is to be Ready, so that
	// this one is closed, when nobody waits for a reply over it any more.
	next *line
}

// link is a session and what is known of its connections. Its fields are under
// Client.mu, but not lines and r, which only the methods of session.Owner use.
type link struct {
	c       *Client
	session *session.Session
	line    *line         // where requests go; nil: there is no connection now
	failed  int           // attempts to connect, one after another
	why     error         // the last one has, or the last connection has ended
	again   time.Time     // when the next attempt is
	news    chan struct{} // closed when something of this changes

	lines map[*session.Conn]*line
	r     wire.Reader
}

// tell wakes all who wait for a connection. Client.mu is held.
func (k *link) tell() {
	close(k.news)
	k.news = make(chan struct{})
}

// line returns the connection to use now, and waits for one if need be. If two
// attempts to connect have failed, or the next one is far away, it says so at
// once: the session goes on trying, and those who ask later will find a
// connection.
func (c *Client) line(ctx context.Context) (*line, error) {
	for {
		if err := c.cfg.Set.Banned(); err != nil {
			return nil, err
		}
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, ErrClosed
		}
		if c.link == nil {
			k := &link{c: c, news: make(chan struct{}), lines: map[*session.Conn]*line{}}
			k.session = session.Open(session.Config{
				Host: c.cfg.Host, URL: c.cfg.URL, Set: c.cfg.Set, Log: c.cfg.Log, Options: c.cfg.Options, Pause: k.pause,
			}, k)
			c.link = k
		}
		l, why, news := c.link.line, c.link.why, c.link.news
		down := c.link.failed >= attempts || why != nil && time.Until(c.link.again) > timeout
		c.mu.Unlock()
		switch {
		case l != nil:
			return l, nil
		case down:
			return nil, &wire.TransportError{Err: why}
		}
		select {
		case <-news:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// pause: an attempt to connect has come to nothing, or a connection has ended,
// and the next attempt is in d. Status 429 or a ban is no fault of the
// connection, and whoever waits learns of a ban from the pools.
func (k *link) pause(err error, d time.Duration) {
	k.c.mu.Lock()
	defer k.c.mu.Unlock()
	refused, ok := errors.AsType[*wire.Error](err)
	if limited := errors.Is(err, pool.ErrBanned) || ok && refused.Limited(); err != nil && !limited {
		k.failed++
		k.why = err
	}
	k.again = time.Now().Add(d)
	k.tell()
}

// Opened is a method of session.Owner.
func (k *link) Opened(conn *session.Conn) {
	l := &line{conn: conn}
	k.lines[conn] = l
	c := k.c
	c.mu.Lock()
	if c.closed || !c.cfg.Limits || c.known {
		c.mu.Unlock()
		k.use(l)
		return
	}
	c.timed = time.Now()
	c.work.Go(func() {
		p, err := c.send(c.ctx, clockRequest, l)
		if err != nil {
			conn.Fail(err)
			return
		}
		c.put(p)
		c.mu.Lock()
		c.known = true
		c.mu.Unlock()
		k.use(l)
	})
	c.mu.Unlock()
}

// use lets requests go over a line from now on.
func (k *link) use(l *line) {
	k.c.mu.Lock()
	if l.reason != nil {
		k.c.mu.Unlock()
		return
	}
	l.good = true
	k.failed, k.why = 0, nil
	l.before = k.line
	waits := l.before != nil && l.before.waiting > 0
	if waits {
		l.before.next = l
	}
	k.line = l
	k.tell()
	k.c.mu.Unlock()
	if !waits {
		l.conn.Ready()
	}
}

// Message is a method of session.Owner.
func (k *link) Message(conn *session.Conn, msg []byte) {
	c, l := k.c, k.lines[conn]
	r, err := k.r.Reply(msg)
	switch {
	case r.Event != nil:
		if bytes.Contains(r.Event, []byte(`"serverShutdown"`)) {
			conn.Replace("serverShutdown")
		}
		return
	case r.ID == 0 && r.Err != nil:
		// It has not understood a request. Whose it is nobody knows; that one
		// will wait in vain.
		c.log.Error(journal.Refused, journal.Status, r.Err.Status, journal.Code, r.Err.Code, journal.Text, r.Err.Msg)
		return
	case r.ID == 0:
		c.bad(Request{}, msg, err)
		return
	}
	c.mu.Lock()
	l.heard = time.Now()
	var ready *line
	for _, p := range c.places {
		if p.id == r.ID {
			p.buffer = append(p.buffer[:0], r.Result...)
			p.reply, p.result, p.err = r, p.buffer, err
			p.reply.Result = nil // that is gone when we return
			ready = p.leave()
			p.done <- struct{}{}
			break
		}
	}
	// If there is no such place, the reply has come too late.
	c.mu.Unlock()
	ready.takeOver()
}

// Closed is a method of session.Owner.
func (k *link) Closed(conn *session.Conn, err error) {
	c, l := k.c, k.lines[conn]
	delete(k.lines, conn)
	c.mu.Lock()
	l.reason = err
	next := l.next
	l.next = nil
	for _, p := range c.places {
		if p.id != 0 && p.line == l {
			p.lost = err
			p.leave()
			p.done <- struct{}{}
		}
	}
	k.drop(l)
	for _, x := range k.lines {
		if x.before == l {
			x.before = nil
		}
	}
	if !l.good {
		k.failed++
	}
	k.why = err
	c.mu.Unlock()
	next.takeOver()
}

// drop: no request goes over l any more. If it was taking over from another
// one, that goes on. Client.mu is held.
func (k *link) drop(l *line) {
	if k.line == l {
		k.line = l.before
	}
}

// expect gives a place to a request that goes over l, or over the present line
// if that is nil. It returns the line, or nil if there is none or it has ended.
func (c *Client) expect(l *line, p *place, id int64) *line {
	c.mu.Lock()
	defer c.mu.Unlock()
	if l == nil && c.link != nil {
		l = c.link.line
	}
	if l == nil || l.reason != nil {
		return nil
	}
	p.id, p.line = id, l
	l.waiting++
	return l
}

// leave ends the wait of a place. If it was the last one on a line that is
// replaced, the line that takes over is returned, for takeOver. Client.mu is
// held.
func (p *place) leave() (ready *line) {
	l := p.line
	p.id, p.line = 0, nil
	l.waiting--
	if l.waiting == 0 && l.next != nil {
		ready = l.next
		l.next = nil
	}
	return ready
}

// takeOver closes the line before l. Client.mu must not be held: the session
// may be calling us.
func (l *line) takeOver() {
	if l != nil {
		l.conn.Ready()
	}
}

// forget ends the wait of a place that has had enough. It returns false if the
// reply, or the end of the line, has come at the same moment. If silent, and
// nothing has come over the line since the request was sent, the line is of no
// use and is replaced.
func (c *Client) forget(p *place, sent time.Time, silent bool) bool {
	c.mu.Lock()
	if p.id == 0 {
		c.mu.Unlock()
		<-p.done // or it would wait there for the next request
		return false
	}
	l := p.line
	ready := p.leave()
	silent = silent && !l.heard.After(sent)
	if silent && c.link != nil {
		c.link.drop(l)
	}
	c.mu.Unlock()
	ready.takeOver()
	if silent {
		l.conn.Fail(session.ErrSilent)
	}
	return true
}
