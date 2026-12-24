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

// Package rest makes requests to one host of the exchange over HTTP: waits for
// the right to make one, sends it, tells the pool what the reply says of the
// limits, and tries once more if the connection or the exchange fails.
package rest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/pequin/rscl"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/journal"
)

const (
	// spare is how many requests of one pool may have a connection and wait for
	// the pool, besides those that the pool lets be on their way at a time. So
	// the pool knows of them, and turns away those that wait in vain.
	spare = 2

	// attempts is how many times a request is sent: once, and once more.
	attempts = 2

	// timeout is how long an attempt may take unless the request tells. The
	// pool is taken all that time, so it is short.
	timeout = 5 * time.Second
)

var (
	// ErrClosed: the Client has been closed.
	ErrClosed = errors.New("rest: closed")

	// ErrArgument: the exchange would refuse such a request, so it has not been
	// sent. A refusal has its weight, too.
	ErrArgument = errors.New("rest: wrong argument")
)

// TransportError: there is no reply. The connection could not be opened, broke,
// or was silent for too long, and so did the second one.
type TransportError struct {
	Err error // of rscl or net, the last one
}

func (e *TransportError) Error() string { return "rest: no reply: " + e.Err.Error() }
func (e *TransportError) Unwrap() error { return e.Err }

// Config is what a Client is made of.
type Config struct {
	Host    string        // as the files of the limiter call it
	URL     string        // https://…
	Set     *pool.Set     // gives the right to every request
	Log     *slog.Logger  // nil: slog.Default
	Options []rscl.Option // a proxy, TLS, a source address
}

// Client makes requests to one host. It opens connections as it needs them and
// uses them again; the exchange closes those that are idle for some minutes. It
// is safe for concurrent use.
type Client struct {
	cfg Config
	log *slog.Logger

	mu     sync.Mutex
	places map[string]*places // by pool, so that those who wait for one do not hold up the others
	closed bool
	all    []*rscl.Client
	idle   []*rscl.Client // the last used at the end
}

// places is for the requests of one pool that have a connection.
type places struct {
	taken    chan struct{}
	parallel int
}

// Request is a GET.
type Request struct {
	Name    string        // of the record in the weights file: "depth"
	Size    int           // that the weight depends on, see pool.Call
	Path    string        // "/fapi/v1/depth"
	Query   *rscl.Query   // may be nil
	Timeout time.Duration // of one attempt; 0: 5 seconds
}

// New makes a client. It does not connect yet.
func New(cfg Config) *Client {
	return &Client{
		cfg: cfg, log: journal.New(cfg.Log).With(journal.Host, cfg.Host),
		places: map[string]*places{},
	}
}

// Close closes all connections. Requests on their way fail.
func (c *Client) Close() {
	c.mu.Lock()
	c.closed = true
	all := c.all
	c.all, c.idle = nil, nil
	c.mu.Unlock()
	for _, conn := range all {
		_ = conn.Abort()
	}
}

// Get waits for the right to make a request and makes it. The response has
// status 2xx; release it when done with the body.
//
// Errors:
//
//   - *TransportError: no reply, twice;
//   - *wire.Error: the exchange has refused. Status 5xx and 403 mean that it
//     does not work, and it was asked twice; others, that the request is wrong;
//   - errors of pool.Set.Acquire;
//   - rscl.ErrInvalidRequest: a mistake in Path or Query;
//   - ErrClosed, and the error of ctx.
func (c *Client) Get(ctx context.Context, req Request) (*rscl.Response, error) {
	place := c.place(req)
	select {
	case place <- struct{}{}:
		defer func() { <-place }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	var failed error
	for i := range attempts {
		r, err := c.attempt(ctx, req, i > 0)
		if err == nil {
			return r, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if !again(err) {
			return nil, err
		}
		failed = err
	}
	return nil, failed
}

// Read makes a request, as Get does, and reads the reply with read. That must
// not keep parts of the message: they are valid only until it returns.
//
// Besides the errors of Get there is *wire.FormatError: the reply is not what
// read expects. That is written to the log.
func (c *Client) Read[T any](ctx context.Context, req Request, read func(r *wire.Reader) T) (T, error) {
	var none T
	resp, err := c.Get(ctx, req)
	if err != nil {
		return none, err
	}
	defer resp.Release()
	var r wire.Reader
	r.Reset(resp.Body)
	v := read(&r)
	if err := r.End(); err != nil {
		c.log.Error(journal.BadFormat, journal.Call, c.call(req), journal.Err, err, journal.Text, string(resp.Body[:min(len(resp.Body), 500)]))
		return none, err
	}
	return v, nil
}

// List is Read for a reply that is an array; read reads an element of it.
func (c *Client) List[T any](ctx context.Context, req Request, read func(r *wire.Reader) T) ([]T, error) {
	return c.Read(ctx, req, func(r *wire.Reader) []T {
		var all []T
		for range r.Array() {
			all = append(all, read(r))
		}
		return all
	})
}

// Named is a query that begins with a symbol or a pair. It must be there.
func Named(name, value string) (*rscl.Query, error) {
	if value == "" {
		return nil, fmt.Errorf("%w: no %s", ErrArgument, name)
	}
	return new(rscl.Query).Set(name, value), nil
}

// Limit adds how many records to return, from 1 to most.
func Limit(q *rscl.Query, limit, most int) error {
	if limit < 1 || limit > most {
		return fmt.Errorf("%w: limit %d, may be from 1 to %d", ErrArgument, limit, most)
	}
	q.Set("limit", strconv.Itoa(limit))
	return nil
}

// place returns where a request waits for its turn to take a connection.
func (c *Client) place(req Request) chan struct{} {
	name, parallel := c.cfg.Set.Parallel(pool.Call{Host: c.cfg.Host, Name: req.Name, Size: req.Size})
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.places[name]
	if p == nil {
		p = &places{make(chan struct{}, parallel+spare), parallel}
		c.places[name] = p
	}
	return p.taken
}

// again reports whether another connection may help.
func again(err error) bool {
	if e, ok := errors.AsType[*wire.Error](err); ok {
		return e.Status >= 500 || e.Status == 403
	}
	_, ok := errors.AsType[*TransportError](err)
	return ok
}

// attempt sends the request once. If the exchange cannot have received it, it
// goes out again over another connection, by the same right.
func (c *Client) attempt(ctx context.Context, req Request, fresh bool) (*rscl.Response, error) {
	// Connect first: the pool is not to be held for so long.
	conn, err := c.take(ctx, fresh)
	if err != nil {
		return nil, err
	}
	ticket, err := c.cfg.Set.Acquire(ctx, pool.Call{Host: c.cfg.Host, Name: req.Name, Size: req.Size})
	if err != nil {
		c.put(conn)
		return nil, err
	}
	defer ticket.Lost()

	r, err := c.do(ctx, conn, ticket, req)
	if errors.Is(err, rscl.ErrInvalidRequest) { // a mistake in the program
		c.put(conn)
		return nil, err
	}
	if notSent(err) && ctx.Err() == nil {
		c.lost(req, err)
		c.drop(conn)
		if conn, err = c.take(ctx, true); err != nil {
			return nil, err
		}
		r, err = c.do(ctx, conn, ticket, req)
	}
	if err != nil {
		if ctx.Err() == nil {
			c.lost(req, err)
		}
		c.drop(conn)
		return nil, &TransportError{err}
	}
	reply, refused := wire.Response(r.Status, r.Header, r.Body)
	ticket.Done(reply)
	c.put(conn)
	if refused != nil {
		r.Release()
		if refused.Limited() {
			return nil, refused // it is in the log
		}
		c.log.Warn(journal.Refused, journal.Call, c.call(req), journal.Status, refused.Status, journal.Code, refused.Code, journal.Text, refused.Msg)
		return nil, refused
	}
	return r, nil
}

// notSent reports whether the exchange cannot have received the request.
func notSent(err error) bool {
	return errors.Is(err, rscl.ErrNotSent) || errors.Is(err, rscl.ErrNotConnected)
}

func (c *Client) do(ctx context.Context, conn *rscl.Client, ticket *pool.Ticket, req Request) (*rscl.Response, error) {
	limit := req.Timeout
	if limit <= 0 {
		limit = timeout
	}
	if deadline, ok := ctx.Deadline(); ok {
		limit = min(limit, max(time.Until(deadline), 1))
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Abort() })
	defer stop()
	ticket.Sending()
	return conn.Do(&rscl.Request{Method: "GET", Path: req.Path, Query: req.Query, Timeout: limit})
}

func (c *Client) call(req Request) string {
	return pool.Call{Host: c.cfg.Host, Name: req.Name, Size: req.Size}.String()
}

func (c *Client) lost(req Request, err error) {
	c.log.Warn(journal.Lost, journal.Call, c.call(req), journal.Err, err)
}

// take returns a connection that nobody uses. fresh asks for a new one.
func (c *Client) take(ctx context.Context, fresh bool) (*rscl.Client, error) {
	for !fresh {
		c.mu.Lock()
		if len(c.idle) == 0 {
			c.mu.Unlock()
			break
		}
		conn := c.idle[len(c.idle)-1]
		c.idle = c.idle[:len(c.idle)-1]
		c.mu.Unlock()
		if conn.IsConnected() {
			return conn, nil
		}
		c.drop(conn) // the exchange has closed it
	}

	conn := rscl.New(c.cfg.URL, slices.Concat([]rscl.Option{rscl.HandshakeTimeout(timeout)}, c.cfg.Options)...)
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	c.all = append(c.all, conn)
	c.mu.Unlock()

	start := time.Now()
	if err := c.connect(ctx, conn); err != nil {
		c.drop(conn)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		c.log.Warn(journal.NoConnect, journal.Err, err)
		return nil, &TransportError{err}
	}
	c.log.Info(journal.Connected, "took", time.Since(start))
	return conn, nil
}

// connect gives up when ctx ends or the client is closed.
func (c *Client) connect(ctx context.Context, conn *rscl.Client) error {
	done := make(chan error, 1)
	go func() { done <- conn.Connect() }()
	for {
		var retry <-chan time.Time
		select {
		case err := <-done:
			if err == nil && c.isClosed() {
				_ = conn.Abort()
				return ErrClosed
			}
			return err
		case <-ctx.Done():
			// Abort does nothing if Connect has not started yet.
			_ = conn.Abort()
			retry = time.After(10 * time.Millisecond)
		}
		select {
		case err := <-done:
			if err == nil {
				_ = conn.Abort()
			}
			return ctx.Err()
		case <-retry:
		}
	}
}

func (c *Client) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// put gives a connection back.
func (c *Client) put(conn *rscl.Client) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.idle = append(c.idle, conn)
	needed := 0
	for _, p := range c.places {
		needed += p.parallel
	}
	if len(c.idle) > needed { // second attempts open more than are needed
		oldest := c.idle[0]
		c.idle = slices.Delete(c.idle, 0, 1)
		c.all = slices.DeleteFunc(c.all, func(x *rscl.Client) bool { return x == oldest })
		_ = oldest.Abort()
	}
}

// drop closes a connection that is of no use any more.
func (c *Client) drop(conn *rscl.Client) {
	_ = conn.Abort()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.all = slices.DeleteFunc(c.all, func(x *rscl.Client) bool { return x == conn })
}
