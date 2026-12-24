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

// Package session keeps a WebSocket connection to the exchange alive: opens it,
// watches it, opens it again when it breaks, and replaces it in good time
// before the exchange closes it.
//
// What is said over the connection is the business of its Owner: the requests
// to subscribe and the events of a stream, or the requests and replies of
// WS-API.
package session

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/pequin/wscl"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/journal"
)

const (
	// Every second a Ping goes out, unless the last one is still without an
	// answer. A connection from which nothing at all has come for so long is
	// silent.
	beat   = time.Second
	silent = 10 * time.Second

	// While messages of the owner wait for their turn, a Ping would hold them
	// up. It has to wait until the exchange has not been heard for so long.
	patient = 5 * time.Second

	// skew is by how much one server of the exchange may be late with an event
	// against another.
	skew = 250 * time.Millisecond

	// settleIn is how long a connection that is replaced has to bring what is
	// still on its way.
	settleIn = 10 * time.Second

	// readyIn is how long a new connection may take until Ready.
	readyIn = 30 * time.Second

	// Pauses between attempts to connect grow from minDelay to maxDelay. A
	// connection that has lived for good starts anew without a pause.
	minDelay = time.Second
	maxDelay = 30 * time.Second
	good     = time.Minute

	// A connection is replaced when from 1/ahead+1/spread to 1/ahead of its
	// lifetime is left, so that those opened together are not replaced together:
	// of 24 hours, that is from an hour and a half to half an hour. The owner may
	// do it sooner.
	ahead  = 48
	spread = 24

	// homeAgain is how long a session stays at the other address after it has
	// had to leave its own.
	homeAgain = time.Hour
)

// Why a connection has ended, besides the errors of wscl.
var (
	ErrSilent   = errors.New("session: the exchange has gone silent")
	ErrNotReady = errors.New("session: the connection has not got ready in time")
	ErrReplaced = errors.New("session: another connection has taken over")
	ErrClosed   = errors.New("session: closed")
)

// Owner is who uses the connection. Its methods are called one at a time, also
// when two connections are alive. They may call the methods of Conn, but not
// Close of the Session.
type Owner interface {
	// Opened: c is open. Now is the time to Send what it needs to be told.
	Opened(c *Conn)

	// Message: a text has come. msg is valid until the method returns.
	Message(c *Conn, msg []byte)

	// Closed: nothing will come from c any more. If err is ErrReplaced, the
	// connection that is Ready goes on in its place.
	Closed(c *Conn, err error)
}

// Config is what a Session is made of.
type Config struct {
	Host    string        // as the files of the limiter call it
	URL     string        // wss://…
	Set     *pool.Set     // gives the right to connect, and the limits of a connection
	Log     *slog.Logger  // nil: slog.Default
	Options []wscl.Option // a proxy, TLS

	// Permit is asked before every attempt to connect and waits until there may
	// be one. replacing: there is a connection, and this one is to take over.
	// done is called when the new connection is Ready or it has come to
	// nothing. An error of Permit counts as a failed attempt. nil: go ahead.
	Permit func(ctx context.Context, replacing bool) (done func(), err error)

	// Later tells whether the attempt to connect that waits for the limits of the
	// exchange can go after those of others, see pool.Set.Dial. nil: it cannot.
	Later func() bool

	// Pause is told when the session is about to wait before the next attempt to
	// connect, for how long, and why the last one has come to nothing; nil if
	// it has not, but the connection has ended since. It may be nil.
	Pause func(err error, d time.Duration)

	// Other is a second address with the same data. The session goes there when
	// it does not work at Host: no connection, or one that does not live for a
	// minute, or see Conn.Elsewhere. After an hour it tries to come back, and
	// does not let go of the other one before that works. Zero: there is none.
	Other Address
}

// Address is a server of the exchange: Host and URL as in Config.
type Address struct{ Host, URL string }

// Session is a connection that is always there, except for the moments when it
// is not. It is safe for concurrent use.
type Session struct {
	cfg    Config
	owner  Owner
	log    *slog.Logger
	ctx    context.Context
	cancel context.CancelFunc
	work   sync.WaitGroup
	turn   chan struct{} // held during a call of the owner; those who wait go in order

	mu   sync.Mutex
	away bool      // the next connection is to be at Other,
	home time.Time // and from then on not any more
}

// Open starts to connect and returns at once.
func Open(cfg Config, owner Owner) *Session {
	s := &Session{cfg: cfg, owner: owner, log: journal.New(cfg.Log), turn: make(chan struct{}, 1)}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.work.Go(s.run)
	return s
}

// Close closes the connection. After it returns, the owner is not called any
// more.
func (s *Session) Close() {
	s.cancel()
	s.work.Wait()
}

// run keeps one connection, current, and now and then opens the next one.
func (s *Session) run() {
	var delay time.Duration
	current := s.open(&delay, false)
	for current != nil {
		c := current
		lifetime := time.AfterFunc(time.Until(c.until), func() { c.Replace("lifetime") })
		var home *time.Timer
		if c.away {
			home = time.AfterFunc(time.Until(s.back()), func() { c.Replace("address") })
		}
		select {
		case <-s.ctx.Done():
			current.end(ErrClosed)
			current = nil
		case <-current.over:
			delay = s.after(current, delay)
			current = s.open(&delay, false)
		case <-current.old:
			c.log.Info(journal.Replacing, "why", current.why)
			current = s.takeOver(current)
		}
		lifetime.Stop()
		if home != nil {
			home.Stop()
		}
	}
}

// after is the pause before the next attempt after a connection that has ended.
func (s *Session) after(c *Conn, before time.Duration) time.Duration {
	if time.Since(c.opened) >= good {
		return 0
	}
	s.failed(c.away)
	return longer(before)
}

// where tells the address of the next attempt.
func (s *Session) where() (a Address, away bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.away && !time.Now().Before(s.home) {
		s.away = false
	}
	if s.away {
		return s.cfg.Other, true
	}
	return Address{s.cfg.Host, s.cfg.URL}, false
}

// failed: an address does not work. The next attempt is at the other one.
func (s *Session) failed(away bool) {
	s.leave(away, homeAgain)
}

func (s *Session) leave(away bool, stay time.Duration) {
	if s.cfg.Other.URL == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.away = !away; s.away {
		s.home = time.Now().Add(stay)
	}
}

// back is when to try to come back from the other address.
func (s *Session) back() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.home
}

// takeOver opens the next connection and returns it when it is ready. If it
// does not work out, the next one is tried, for as long as it takes. The current
// one goes on meanwhile; if it breaks, that changes nothing here.
func (s *Session) takeOver(current *Conn) *Conn {
	var delay time.Duration
	for {
		next := s.open(&delay, true)
		if next == nil { // Close
			return current
		}
		select {
		case <-next.ready:
			if s.settle(current, next) {
				current.end(ErrReplaced)
				return next
			}
			delay = s.after(next, delay)
		case <-next.over:
			delay = s.after(next, delay)
		case <-s.ctx.Done():
			next.end(ErrClosed)
			return current
		}
	}
}

// settle waits until current has brought all that the exchange has sent before
// next was ready. The rest next will bring. It returns false if next has ended
// meanwhile.
func (s *Session) settle(current, next *Conn) bool {
	from := time.Now()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for !current.Settled(from) && time.Since(from) < settleIn {
		select {
		case <-tick.C:
		case <-current.over:
			return true
		case <-next.over:
			return false
		case <-s.ctx.Done():
			return true
		}
	}
	return true
}

// open tries until a connection is open. It returns nil after Close.
func (s *Session) open(delay *time.Duration, replacing bool) *Conn {
	var last error
	for {
		if *delay > 0 && !s.pause(last, *delay/2+rand.N(*delay/2)) {
			return nil
		}
		at, away := s.where()
		log := s.log.With(journal.Host, at.Host)
		c, err := s.connect(at, away, log, replacing)
		if err == nil {
			return c
		}
		if s.ctx.Err() != nil {
			return nil
		}
		last = err
		if ban, ok := errors.AsType[*pool.BanError](err); ok {
			if !s.pause(err, time.Until(ban.Until)) {
				return nil
			}
			*delay = minDelay // not all at the same moment
			continue
		}
		*delay = longer(*delay)
		attrs := []any{journal.Err, err, "again", *delay}
		if e, ok := errors.AsType[*wire.Error](err); ok && e.Limited() {
			// It is in the log, and is about us, not about the address.
			continue
		} else if ok {
			log.Warn(journal.Refused, append(attrs, journal.Status, e.Status, journal.Code, e.Code, journal.Text, e.Msg)...)
		} else {
			log.Warn(journal.NoConnect, attrs...)
		}
		s.failed(away)
	}
}

func longer(delay time.Duration) time.Duration {
	return min(max(2*delay, minDelay), maxDelay)
}

// pause waits before the next attempt. It returns false if the session is closed
// meanwhile.
func (s *Session) pause(why error, d time.Duration) bool {
	if s.cfg.Pause != nil {
		s.cfg.Pause(why, d)
	}
	return s.sleep(d)
}

// sleep returns false if the session is closed meanwhile.
func (s *Session) sleep(d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-s.ctx.Done():
		return false
	}
}

// connect makes one attempt.
func (s *Session) connect(at Address, away bool, log *slog.Logger, replacing bool) (_ *Conn, err error) {
	done := func() {}
	if s.cfg.Permit != nil {
		if done, err = s.cfg.Permit(s.ctx, replacing); err != nil {
			return nil, err
		}
		done = sync.OnceFunc(done)
	}
	defer func() {
		if err != nil {
			done()
		}
	}()
	ticket, err := s.cfg.Set.Dial(s.ctx, at.Host, s.cfg.Later)
	if err != nil {
		return nil, err
	}
	defer ticket.Lost()

	c := &Conn{
		session: s, done: done, away: away, log: log, ws: wscl.New(at.URL, s.cfg.Options...), socket: s.cfg.Set.Socket(at.Host),
		wake: make(chan struct{}, 1), ready: make(chan struct{}), old: make(chan struct{}), over: make(chan struct{}),
	}
	opened := make(chan struct{})
	c.ws.Listen.Text(func(msg []byte) {
		<-opened
		c.call(func() { s.owner.Message(c, msg) })
	})
	c.ws.Listen.Ping(func([]byte) { c.hear() })
	c.ws.Listen.Pong(func([]byte) { c.pong() })

	start := time.Now()
	err = s.abortable(c.ws)
	if e, ok := errors.AsType[*wscl.HandshakeError](err); ok && e.StatusCode != 0 {
		reply, refused := wire.Response(e.StatusCode, headerOf(e.Header), e.Body)
		ticket.Done(reply)
		if refused != nil {
			err = refused
		}
	}
	if err != nil {
		return nil, err
	}
	reply, _ := wire.Response(http.StatusSwitchingProtocols, headerOf(c.ws.Info().ResponseHeader), nil)
	ticket.Done(reply)

	c.opened = time.Now()
	c.hear() // and maybe a Ping has been heard already
	life := c.socket.Lifetime
	c.until = c.opened.Add(life - life/ahead - rand.N(life/spread))
	log.Info(journal.Connected, "took", c.opened.Sub(start))
	c.call(func() { s.owner.Opened(c) })
	close(opened)
	s.work.Go(c.wait)
	s.work.Go(c.send)
	s.work.Go(c.watch)
	return c, nil
}

// abortable connects, and gives up at once on Close.
func (s *Session) abortable(ws *wscl.WebSocket) error {
	done := make(chan struct{})
	var stopped sync.WaitGroup
	stopped.Go(func() {
		select {
		case <-s.ctx.Done():
		case <-done:
			return
		}
		for { // Abort does nothing if Connect has not started yet
			_ = ws.Abort()
			select {
			case <-time.After(10 * time.Millisecond):
			case <-done:
				return
			}
		}
	})
	err := ws.Connect()
	close(done)
	stopped.Wait()
	if err == nil && s.ctx.Err() != nil {
		_ = ws.Abort()
		_ = ws.Wait()
		err = ErrClosed
	}
	return err
}

func headerOf(h http.Header) func(string) (string, bool) {
	return func(name string) (string, bool) {
		v := h.Get(name)
		return v, v != ""
	}
}
