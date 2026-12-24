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

// Package wsapi makes requests to the WS-API of Binance, as package rest does to
// REST: it waits for the right to make a request, makes it, tells the pool what
// the exchange has said about the limits, and tries once more if the connection
// or the exchange fails.
//
// All requests go over one connection, several at a time, and the replies come
// in any order. A request has a number, its id, and the reply has it too; that
// is how they find each other.
package wsapi

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/pequin/wscl"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/journal"
)

const (
	// attempts is how many times a request is sent, and how many attempts to
	// connect in a row must fail until we say so.
	attempts = 2

	// timeout is how long an attempt may take unless the request tells, from
	// when it is sent: a place in the pool is taken all that time. To connect may
	// take as long, and so may the pause before it.
	timeout = 5 * time.Second

	// idle is how long the connection stays without requests.
	idle = 5 * time.Minute

	// Replies have no time in them, and the clock of the pool gets worse the
	// longer it has not heard any: by 1.8 seconds an hour. So late would every
	// minute begin.
	clockEvery = time.Minute

	// kept is how large a buffer may be to be used again.
	kept = 1 << 20
)

// ErrClosed: the Client has been closed.
var ErrClosed = errors.New("wsapi: closed")

// Config is what a Client is made of.
type Config struct {
	Host    string        // as the files of the limiter call it
	URL     string        // wss://…
	Set     *pool.Set     // gives the right to every request and to connect
	Log     *slog.Logger  // nil: slog.Default
	Options []wscl.Option // a proxy, TLS

	// Limits: every reply tells all limits of the host, and nothing else opens
	// its pool. Then the first connection begins with a request for the time.
	Limits bool
}

// Client makes requests to one host. It connects when there is a request, and
// lets go of the connection when there has been none for five minutes. It is
// safe for concurrent use.
type Client struct {
	cfg    Config
	log    *slog.Logger
	ctx    context.Context // until Close
	cancel context.CancelFunc
	work   sync.WaitGroup // what goes on without anybody waiting for it

	// Every request on its way has a place. There are as many as the pool lets
	// be on their way at a time, and they are used again and again.
	places []*place
	free   chan *place

	mu     sync.Mutex
	closed bool
	known  bool      // the limits, if Config.Limits
	last   int64     // the id of the last request; none is given out twice
	link   *link     // nil: no connection is needed
	busy   int       // requests that somebody waits for
	used   time.Time // when the last of them ended
	idle   *time.Timer
	timed  time.Time // when the exchange was asked for the time
}

// Request is a method of the API.
type Request struct {
	Name    string         // of the method and of the record in the weights file: "depth"
	Size    int            // that the weight depends on, see pool.Call
	Params  map[string]any // may be nil
	Timeout time.Duration  // of one attempt; 0: 5 seconds
}

// New makes a client. It does not connect yet.
func New(cfg Config) *Client {
	cfg.Options = slices.Concat([]wscl.Option{wscl.HandshakeTimeout(timeout)}, cfg.Options)
	c := &Client{cfg: cfg, log: journal.New(cfg.Log).With(journal.Host, cfg.Host)}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	_, n := cfg.Set.Parallel(c.call(Request{Name: "time"}))
	c.free = make(chan *place, n)
	for range n {
		p := &place{done: make(chan struct{}, 1), timer: time.NewTimer(time.Hour)}
		p.timer.Stop()
		c.places = append(c.places, p)
		c.free <- p
	}
	c.idle = time.AfterFunc(time.Hour, c.rest)
	c.idle.Stop()
	return c
}

// Close closes the connection. Requests on their way fail.
func (c *Client) Close() {
	c.mu.Lock()
	c.closed = true
	k := c.link
	c.link = nil
	c.idle.Stop()
	if k != nil {
		k.tell()
	}
	c.mu.Unlock()
	c.cancel()
	if k != nil {
		k.session.Close()
	}
	c.work.Wait()
}

// Read makes a request and reads the result with read. That must not keep parts
// of the message: they are valid only until it returns.
//
// Errors:
//
//   - *wire.TransportError: no reply, twice, or no connection;
//   - *wire.Error: the exchange has refused. Status 5xx and 403 mean that it
//     does not work, and it was asked twice; others, that the request is wrong;
//   - *wire.FormatError: the reply is not what read expects. That is written to
//     the log;
//   - errors of pool.Set.Acquire;
//   - ErrClosed, and the error of ctx.
func (c *Client) Read[T any](ctx context.Context, req Request, read func(r *wire.Reader) T) (T, error) {
	var none T
	p, err := c.get(ctx, req)
	if err != nil {
		return none, err
	}
	defer c.put(p)
	var r wire.Reader
	r.Reset(p.result)
	v := read(&r)
	if err := r.End(); err != nil {
		c.bad(req, p.result, err)
		return none, err
	}
	return v, nil
}

// List is Read for a result that is an array; read reads an element of it.
func (c *Client) List[T any](ctx context.Context, req Request, read func(r *wire.Reader) T) ([]T, error) {
	return c.Read(ctx, req, func(r *wire.Reader) []T {
		var all []T
		for range r.Array() {
			all = append(all, read(r))
		}
		return all
	})
}

func (c *Client) call(req Request) pool.Call {
	return pool.Call{Host: c.cfg.Host, Name: req.Name, Size: req.Size}
}

func (c *Client) bad(req Request, text []byte, err error) {
	c.log.Error(journal.BadFormat, journal.Call, c.call(req).String(), journal.Err, err, journal.Text, string(text[:min(len(text), 500)]))
}

// get makes a request and returns the place that has the result; put it back.
func (c *Client) get(ctx context.Context, req Request) (*place, error) {
	c.begin()
	defer c.end()
	var failed error
	for range attempts {
		p, err := c.attempt(ctx, req)
		if err == nil {
			return p, nil
		}
		if !wire.Again(err) {
			return nil, err
		}
		failed = err
	}
	return nil, failed
}

// Connect makes a connection if there is none. If Config.Limits, the pool is open
// after the first one; whoever waits for that before he makes a request, waits
// for ever without this.
func (c *Client) Connect(ctx context.Context) error {
	c.begin()
	defer c.end()
	_, err := c.line(ctx)
	return err
}

// begin and end tell when the connection is not needed any more.
func (c *Client) begin() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.busy++
}

func (c *Client) end() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.busy--
	c.used = time.Now()
	if c.busy == 0 && !c.closed {
		c.idle.Reset(idle)
	}
}

// rest closes the connection if there has been no request for so long.
func (c *Client) rest() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.busy > 0 || c.link == nil || time.Since(c.used) < idle {
		return
	}
	c.work.Go(c.link.session.Close)
	c.link = nil
}

// attempt sends the request once.
func (c *Client) attempt(ctx context.Context, req Request) (*place, error) {
	for {
		// Connect first: the pool is not to be held for so long. And whoever
		// holds it must not wait for a connection, which draws from it too.
		if _, err := c.line(ctx); err != nil {
			return nil, err
		}
		c.clock()
		if p, err := c.send(ctx, req, nil); err != errNoLine {
			return p, err
		}
	}
}

// errNoLine: the connection has gone while the request waited for its turn.
var errNoLine = errors.New("wsapi: no connection")

// send waits for the right to make a request and makes it over the line l, or
// over the present one if that is nil. If there is none, it returns errNoLine.
func (c *Client) send(ctx context.Context, req Request, l *line) (*place, error) {
	ticket, err := c.cfg.Set.Acquire(ctx, c.call(req))
	if err != nil {
		return nil, err
	}
	defer ticket.Unused()
	var p *place
	select {
	case p = <-c.free:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err := c.ask(ctx, l, p, ticket, req); err != nil {
		c.put(p)
		return nil, err
	}
	return p, nil
}

// put gives a place back.
func (c *Client) put(p *place) {
	p.reply, p.result, p.err = wire.Reply{}, nil, nil
	if cap(p.buffer) > kept {
		p.buffer = nil
	}
	c.free <- p
}

// ask sends the request, waits for the reply and tells the pool of it.
func (c *Client) ask(ctx context.Context, l *line, p *place, ticket *pool.Ticket, req Request) error {
	c.mu.Lock()
	c.last++
	id := c.last
	c.mu.Unlock()
	msg, err := wire.Request(id, req.Name, req.Params)
	if err != nil {
		return err
	}
	limit := req.Timeout
	if limit <= 0 {
		limit = timeout
	}

	// The place gets the id before the request goes out, since the reply may be
	// here before Send returns.
	if l = c.expect(l, p, id); l == nil {
		return errNoLine
	}
	defer ticket.Lost()
	sent := time.Now()
	ticket.Sending()
	l.conn.Send(msg)
	p.timer.Reset(limit)
	select {
	case <-p.done:
	case <-p.timer.C:
		err = wire.ErrNoReply
	case <-ctx.Done():
		err = ctx.Err()
	}
	if err != nil && c.forget(p, sent, err == wire.ErrNoReply) {
		if err == wire.ErrNoReply {
			c.log.Warn(journal.Lost, journal.Call, c.call(req).String(), journal.Err, err)
			return &wire.TransportError{Err: err}
		}
		return err
	}
	return c.take(p, ticket, req)
}

// take looks at what has come for a place.
func (c *Client) take(p *place, ticket *pool.Ticket, req Request) error {
	if p.lost != nil {
		err := p.lost
		p.lost = nil
		return &wire.TransportError{Err: err}
	}
	clock := req.Name == clockRequest.Name
	if clock && p.err == nil && p.reply.Err == nil {
		var r wire.Reader
		r.Reset(p.result)
		p.reply.Pool.Server, p.reply.Pool.Unit = r.ServerTime()
		p.err = r.End()
	}
	ticket.Done(p.reply.Pool)
	if p.err != nil {
		c.bad(req, p.result, p.err)
		return p.err
	}
	if e := p.reply.Err; e != nil {
		if !e.Limited() { // else it is in the log
			c.log.Warn(journal.Refused, journal.Call, c.call(req).String(), journal.Status, e.Status, journal.Code, e.Code, journal.Text, e.Msg)
		}
		return e
	}
	// Without the limits there is no first connection. Later they are only
	// brought up to date, and what a request has brought is good without them.
	if c.cfg.Limits {
		if err := c.cfg.Set.SetLimits(c.cfg.Host, p.reply.Limits); err != nil {
			if clock { // it is in the log
				return err
			}
		}
	}
	return nil
}

var clockRequest = Request{Name: "time"}

// clock asks for the time of the exchange if it is time to. Nobody waits for
// that, and it does not keep the connection.
func (c *Client) clock() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || time.Since(c.timed) < clockEvery {
		return
	}
	c.timed = time.Now()
	c.work.Go(func() {
		if p, err := c.send(c.ctx, clockRequest, nil); err == nil {
			c.put(p)
		}
	})
}
