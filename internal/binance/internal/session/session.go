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
	// After quiet without anything from the exchange we send a Ping, which
	// every host answers in a fraction of a second, and give it answer to come.
	quiet  = 10 * time.Second
	answer = 5 * time.Second

	// readyIn is how long a new connection may take until Ready.
	readyIn = 30 * time.Second

	// Pauses between attempts to connect grow from minDelay to maxDelay. A
	// connection that has lived for good starts anew without a pause.
	minDelay = time.Second
	maxDelay = 30 * time.Second
	good     = time.Minute

	// A connection is replaced from ahead+spread to ahead before its lifetime
	// ends, so that those opened together are not replaced together.
	ahead  = 30 * time.Minute
	spread = time.Hour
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
}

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
}

// Open starts to connect and returns at once.
func Open(cfg Config, owner Owner) *Session {
	s := &Session{cfg: cfg, owner: owner, log: journal.New(cfg.Log).With(journal.Host, cfg.Host), turn: make(chan struct{}, 1)}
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
	current := s.open(&delay)
	for current != nil {
		c := current
		lifetime := time.AfterFunc(time.Until(c.until), func() { c.Replace("lifetime") })
		select {
		case <-s.ctx.Done():
			current.end(ErrClosed)
			current = nil
		case <-current.over:
			delay = current.delay(delay)
			current = s.open(&delay)
		case <-current.old:
			s.log.Info(journal.Replacing, "why", current.why)
			current = s.takeOver(current)
		}
		lifetime.Stop()
	}
}

// takeOver opens the next connection and returns it when it is ready. If it
// does not work out, the next one is tried, for as long as it takes. The current
// one goes on meanwhile; if it breaks, that changes nothing here.
func (s *Session) takeOver(current *Conn) *Conn {
	var delay time.Duration
	for {
		next := s.open(&delay)
		if next == nil { // Close
			return current
		}
		select {
		case <-next.ready:
			current.end(ErrReplaced)
			return next
		case <-next.over:
			delay = next.delay(delay)
		case <-s.ctx.Done():
			next.end(ErrClosed)
			return current
		}
	}
}

// open tries until a connection is open. It returns nil after Close.
func (s *Session) open(delay *time.Duration) *Conn {
	for {
		if *delay > 0 && !s.sleep(*delay/2+rand.N(*delay/2)) {
			return nil
		}
		c, err := s.connect()
		if err == nil {
			return c
		}
		if s.ctx.Err() != nil {
			return nil
		}
		if ban, ok := errors.AsType[*pool.BanError](err); ok {
			if !s.sleep(time.Until(ban.Until)) {
				return nil
			}
			*delay = minDelay // not all at the same moment
			continue
		}
		*delay = longer(*delay)
		attrs := []any{journal.Err, err, "again", *delay}
		if e, ok := errors.AsType[*wire.Error](err); ok && e.Limited() {
			// It is in the log.
		} else if ok {
			s.log.Warn(journal.Refused, append(attrs, journal.Status, e.Status, journal.Code, e.Code, journal.Text, e.Msg)...)
		} else {
			s.log.Warn(journal.NoConnect, attrs...)
		}
	}
}

func longer(delay time.Duration) time.Duration {
	return min(max(2*delay, minDelay), maxDelay)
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
func (s *Session) connect() (*Conn, error) {
	ticket, err := s.cfg.Set.Dial(s.ctx, s.cfg.Host)
	if err != nil {
		return nil, err
	}
	defer ticket.Lost()

	c := &Conn{
		session: s, ws: wscl.New(s.cfg.URL, s.cfg.Options...), socket: s.cfg.Set.Socket(s.cfg.Host),
		wake: make(chan struct{}, 1), ready: make(chan struct{}), old: make(chan struct{}), over: make(chan struct{}),
	}
	opened := make(chan struct{})
	c.ws.Listen.Text(func(msg []byte) {
		<-opened
		c.call(func() { s.owner.Message(c, msg) })
	})
	c.ws.Listen.Ping(func([]byte) { c.hear() })
	c.ws.Listen.Pong(func([]byte) { c.hear() })

	start := time.Now()
	err = s.abortable(c.ws)
	if e, ok := errors.AsType[*wscl.HandshakeError](err); ok && e.StatusCode != 0 {
		reply, refused := wire.Response(e.StatusCode, headerOf(e.Header), e.Body)
		ticket.Done(reply)
		if refused != nil {
			return nil, refused
		}
	}
	if err != nil {
		return nil, err
	}
	reply, _ := wire.Response(http.StatusSwitchingProtocols, headerOf(c.ws.Info().ResponseHeader), nil)
	ticket.Done(reply)

	c.opened = time.Now()
	c.heard = c.opened
	c.until = c.opened.Add(c.socket.Lifetime - ahead - rand.N(spread))
	s.log.Info(journal.Connected, "took", c.opened.Sub(start))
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
