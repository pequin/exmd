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

package rest

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/rscl"

	"github.com/pequin/exmd/internal/binance/internal/fake"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/wire"
)

const (
	weights = `{"api": {
		"time":   {"pool": "request", "weight": 1, "service": true},
		"depth":  {"pool": "request", "weight": 10},
		"rate":   {"pool": "funding"},
		"stats":  {"pool": "data"},
		"ticker": {"pool": "ticker"},
		"extra":  {"pool": "extra"}
	}}`
	limits = `{"pools": {
		"request": {"usage": "reply", "windows": [{"kind": "weight", "every": "1m", "limit": 100}]},
		"funding": {"usage": "none", "fixed": true, "windows": [{"kind": "raw", "every": "5m", "limit": 500, "sliding": true}]},
		"data":    {"usage": "none", "fixed": true, "windows": [{"kind": "raw", "every": "5m", "limit": 500, "sliding": true}]},
		"ticker":  {"usage": "none", "fixed": true, "windows": [{"kind": "raw", "every": "5m", "limit": 500, "sliding": true}]},
		"extra":   {"usage": "none", "fixed": true, "windows": [{"kind": "raw", "every": "5m", "limit": 500, "sliding": true}]}
	}, "hosts": {"api": {"tells": {"weight": "request"}}}}`
)

type logs struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logs) count(what string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Count(l.b.String(), what)
}

// exchange counts the weight of what has come to it.
type exchange struct {
	fake.HTTP
	mu     sync.Mutex
	used   map[int64]int
	came   []string // the paths
	answer func(n, conn int, path string) fake.Answer
}

func (e *exchange) handle(n, conn int, r *http.Request) fake.Answer {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.came = append(e.came, r.URL.RequestURI())
	a := fake.Answer{Status: 200, Body: "{}"}
	if e.answer != nil {
		a = e.answer(n, conn, r.URL.Path)
	}
	minute := time.Now().Unix() / 60
	if r.URL.Path == "/depth" {
		if e.used == nil {
			e.used = map[int64]int{}
		}
		e.used[minute] += 10
	}
	if a.Header == nil {
		a.Header = map[string]string{}
	}
	a.Header["X-Mbx-Used-Weight-1m"] = fmt.Sprint(e.used[minute])
	return a
}

func (e *exchange) requests() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.came)
}

// bubble is synctest.Test. rscl keeps channels in a sync.Pool, and one that was
// made in another bubble must not get into this; two collections empty the pool.
func bubble(t *testing.T, f func(t *testing.T)) {
	t.Helper()
	runtime.GC()
	runtime.GC()
	synctest.Test(t, f)
}

func start(t *testing.T, e *exchange) (*Client, *logs) {
	t.Helper()
	return startWith(t, e, limits)
}

// several lets the pool of requests have ten on their way.
var several = strings.Replace(limits, `"request": {"usage": "reply",`, `"request": {"usage": "reply", "parallel": 10,`, 1)

func startWith(t *testing.T, e *exchange, limits string) (*Client, *logs) {
	t.Helper()
	l := &logs{}
	log := slog.New(slog.NewTextHandler(l, &slog.HandlerOptions{Level: slog.LevelDebug}))
	set, err := pool.Open(pool.Config{Weights: []byte(weights), Limits: []byte(limits), Log: log})
	if err != nil {
		t.Fatal(err)
	}
	e.Handle = e.handle
	c := New(Config{Host: "api", URL: "http://exchange", Set: set, Log: log, Options: []rscl.Option{rscl.NetDialer(e.Dial)}})
	return c, l
}

func open(t *testing.T, c *Client) {
	t.Helper()
	answer := func() error {
		r, err := c.Get(t.Context(), Request{Name: "time", Path: "/time"})
		if err == nil {
			r.Release()
		}
		return err
	}
	if err := answer(); err != nil {
		t.Fatal(err)
	}
	if err := c.cfg.Set.SetLimits("api", []pool.Window{{Kind: pool.Weight, Every: time.Minute, Limit: 100}}); err != nil {
		t.Fatal(err)
	}
}

var depth = Request{Name: "depth", Path: "/depth"}

func TestGet(t *testing.T) {
	bubble(t, func(t *testing.T) {
		e := &exchange{answer: func(int, int, string) fake.Answer {
			return fake.Answer{Status: 200, Body: `{"a":1}`, Delay: 20 * time.Millisecond}
		}}
		c, l := start(t, e)
		defer c.Close()
		if _, err := c.Get(t.Context(), depth); err != pool.ErrClosed {
			t.Errorf("before the limits: %v", err)
		}
		open(t, c)
		for range 5 {
			r, err := c.Get(t.Context(), Request{Name: "depth", Path: "/depth", Query: new(rscl.Query).Set("symbol", "BTCUSDT").Set("limit", "5")})
			if err != nil || string(r.Body) != `{"a":1}` {
				t.Fatal(err)
			}
			r.Release()
		}
		if e.Conns() != 1 || e.came[1] != "/depth?symbol=BTCUSDT&limit=5" {
			t.Errorf("%d connections, %q", e.Conns(), e.came)
		}
		if _, err := c.Get(t.Context(), Request{Name: "depth", Path: "no slash"}); !errors.Is(err, rscl.ErrInvalidRequest) || e.Conns() != 1 {
			t.Errorf("a wrong path: %v", err)
		}
		if l.count("level=WARN") > 0 || l.count("took=20ms") != 6 || l.count("used=50") != 1 {
			t.Errorf("log: %s", l.b.String())
		}
	})
}

// TestAttempts: what the exchange does to the first attempts, what comes of it,
// and how much weight we take for spent.
func TestAttempts(t *testing.T) {
	const page = "<html>"
	for _, c := range []struct {
		name  string
		bad   []fake.Answer // to depth, then all is well
		err   string        // "" if the request goes through
		came  int
		conns int
		spent int
	}{
		{"well", nil, "", 1, 1, 10},
		{"breaks", []fake.Answer{{}}, "", 2, 2, 20},
		{"breaks twice", []fake.Answer{{}, {}}, "transport", 2, 2, 20},
		{"silent", []fake.Answer{{Status: 200, Delay: time.Minute}}, "", 2, 2, 20},
		{"502", []fake.Answer{{Status: 502, Body: page}}, "", 2, 2, 20},
		{"403", []fake.Answer{{Status: 403, Body: page}}, "", 2, 2, 20},
		{"502 twice", []fake.Answer{{Status: 502, Body: page}, {Status: 502, Body: page}}, "status 502", 2, 2, 20},
		{"breaks, then 502", []fake.Answer{{}, {Status: 502, Body: page}}, "status 502", 2, 2, 20},
		{"wrong request", []fake.Answer{{Status: 400, Body: `{"code":-1121,"msg":"Invalid symbol."}`}}, "Invalid symbol.", 1, 1, 10},
		{"no such path", []fake.Answer{{Status: 404, Body: page}}, "status 404", 1, 1, 10},
		{"too many", []fake.Answer{{Status: 429, Header: map[string]string{"Retry-After": "7"}}}, "status 429", 1, 1, 10},
		{"a ban", []fake.Answer{{Status: 418, Header: map[string]string{"Retry-After": "120"}}}, "status 418", 1, 1, 10},
	} {
		bubble(t, func(t *testing.T) {
			e := &exchange{}
			i := 0
			e.answer = func(_, _ int, path string) fake.Answer {
				if path == "/depth" && i < len(c.bad) {
					i++
					return c.bad[i-1]
				}
				return fake.Answer{Status: 200, Body: "{}"}
			}
			client, l := start(t, e)
			defer client.Close()
			open(t, client)
			before := e.requests()
			r, err := client.Get(t.Context(), depth)
			if err == nil {
				r.Release()
			}
			_, transport := errors.AsType[*wire.TransportError](err)
			switch {
			case c.err == "" && err == nil, c.err == "transport" && transport, c.err != "" && err != nil && strings.Contains(err.Error(), c.err):
			default:
				t.Errorf("%s: %v, want %q", c.name, err, c.err)
			}
			if came := e.requests() - before; came != c.came {
				t.Errorf("%s: %d requests, want %d", c.name, came, c.came)
			}
			if n := e.Conns(); n != c.conns {
				t.Errorf("%s: %d connections, want %d", c.name, n, c.conns)
			}
			spent := 0
			for line := range strings.Lines(l.b.String()) {
				if strings.Contains(line, "call=api/depth") && strings.Contains(line, "cost=10") {
					spent += 10
				}
			}
			if spent != c.spent {
				t.Errorf("%s: %d of weight taken, want %d", c.name, spent, c.spent)
			}
			refused, limited := l.count("msg=refused"), l.count(`msg="too many requests"`)+l.count("msg=banned")
			if (c.err == "status 429" || c.err == "status 418") != (limited == 1 && refused == 0) {
				t.Errorf("%s: log: %s", c.name, l.b.String())
			}
			time.Sleep(2 * time.Minute) // let the server go
		})
	}
}

// TestSpare: second attempts leave connections behind; not too many are kept.
func TestSpare(t *testing.T) {
	bubble(t, func(t *testing.T) {
		e := &exchange{}
		n := 0
		e.answer = func(_, _ int, path string) fake.Answer {
			if n++; path == "/rate" && n%2 == 0 {
				return fake.Answer{Status: 502}
			}
			return fake.Answer{Status: 200}
		}
		c, _ := start(t, e)
		defer c.Close()
		open(t, c)
		for range 20 {
			r, err := c.Get(t.Context(), Request{Name: "rate", Path: "/rate"})
			if err != nil {
				t.Fatal(err)
			}
			r.Release()
		}
		if c.mu.Lock(); len(c.all) != 2 || len(c.idle) != 2 || e.Conns() != 21 { // of two pools
			t.Errorf("%d connections are kept, %d idle, of %d", len(c.all), len(c.idle), e.Conns())
		}
		c.mu.Unlock()
	})
}

// TestIdle: the exchange has closed the idle connection. Nobody notices, and
// no weight is lost.
func TestIdle(t *testing.T) {
	bubble(t, func(t *testing.T) {
		e := &exchange{}
		c, l := start(t, e)
		defer c.Close()
		open(t, c)
		for range 3 {
			e.Break()
			time.Sleep(time.Minute)
			r, err := c.Get(t.Context(), depth)
			if err != nil {
				t.Fatal(err)
			}
			r.Release()
		}
		if e.requests() != 4 || l.count("level=WARN") > 0 {
			t.Errorf("%d requests, log: %s", e.requests(), l.b.String())
		}
	})
}

// TestNotSent: the connection is found broken when the request is about to go.
// It goes over another one by the same right: the pool is charged once.
func TestNotSent(t *testing.T) {
	bubble(t, func(t *testing.T) {
		e := &exchange{}
		c, l := start(t, e)
		defer c.Close()
		open(t, c)
		hold, err := c.cfg.Set.Acquire(t.Context(), pool.Call{Host: "api", Name: "depth"})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error)
		go func() {
			r, err := c.Get(t.Context(), depth) // takes the connection, waits for the pool
			if err == nil {
				r.Release()
			}
			done <- err
		}()
		synctest.Wait()
		e.Break()
		synctest.Wait()
		hold.Done(pool.Reply{Status: 200})
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if e.requests() != 2 || e.Conns() != 2 || l.count(`msg="connection lost"`) != 1 || l.count("call=api/depth status=200 cost=10") != 2 || l.count("status=0") != 0 {
			t.Errorf("%d requests, %d connections, log: %s", e.requests(), e.Conns(), l.b.String())
		}
	})
}

// TestParallel: a slow reply of one pool does not hold up the others, and there
// are no more connections than that takes.
func TestParallel(t *testing.T) {
	bubble(t, func(t *testing.T) {
		e := &exchange{answer: func(_, _ int, path string) fake.Answer { return fake.Answer{Status: 200, Delay: time.Second} }}
		c, _ := start(t, e)
		defer c.Close()
		open(t, c)
		begin := time.Now()
		var wg sync.WaitGroup
		for _, name := range []string{"depth", "rate", "stats", "ticker"} {
			for range 3 {
				wg.Go(func() {
					r, err := c.Get(t.Context(), Request{Name: name, Path: "/" + name})
					if err != nil {
						t.Error(err)
						return
					}
					r.Release()
				})
			}
		}
		wg.Wait()
		if took := time.Since(begin); took > 3*time.Second || e.Conns() > 12 {
			t.Errorf("12 requests of 4 pools took %v over %d connections", took, e.Conns())
		}
	})
}

// TestSeveral: ten requests of one pool take the time of one, over as many
// connections, and those that wait for the limit of their pool do not hold up
// another pool.
func TestSeveral(t *testing.T) {
	bubble(t, func(t *testing.T) {
		e := &exchange{answer: func(int, int, string) fake.Answer { return fake.Answer{Status: 200, Delay: time.Second} }}
		c, _ := startWith(t, e, several)
		defer c.Close()
		open(t, c)
		get := func(req Request) {
			t.Helper()
			if r, err := c.Get(t.Context(), req); err != nil {
				t.Error(err)
			} else {
				r.Release()
			}
		}
		time.Sleep(time.Until(time.Now().Truncate(time.Minute).Add(61 * time.Second)))
		for range 2 { // the weight is measured
			get(depth)
		}
		time.Sleep(time.Until(time.Now().Truncate(time.Minute).Add(61 * time.Second)))
		begin := time.Now()
		var wg sync.WaitGroup
		for range 25 { // there is room for 10
			wg.Go(func() { get(depth) })
		}
		time.Sleep(1500 * time.Millisecond)
		if e.requests() != 13 {
			t.Errorf("%d requests, want 13", e.requests())
		}
		get(Request{Name: "rate", Path: "/rate"})
		if took := time.Since(begin); took > 3*time.Second {
			t.Errorf("another pool waited %v", took)
		}
		wg.Wait()
		if took := time.Since(begin); took < 2*time.Minute || took > 150*time.Second || e.Conns() > 13 {
			t.Errorf("25 requests took %v over %d connections", took, e.Conns())
		}
	})
}

// TestStops: Get ends when ctx does, whatever it is waiting for, and when the
// client is closed.
func TestStops(t *testing.T) {
	for _, c := range []struct {
		name    string
		connect time.Duration
		delay   time.Duration
		full    bool // the pool is used up
		closed  bool // Close instead of cancel
		want    error
	}{
		{"connecting", 3 * time.Second, 0, false, false, context.Canceled},
		{"waiting for a reply", 0, 4 * time.Second, false, false, context.Canceled},
		{"waiting for the pool", 0, 0, true, false, context.Canceled},
		{"closed while connecting", 3 * time.Second, 0, false, true, ErrClosed},
		{"closed while waiting for a reply", 0, 4 * time.Second, false, true, ErrClosed},
	} {
		bubble(t, func(t *testing.T) {
			e := &exchange{}
			client, _ := start(t, e)
			open(t, client)
			if c.full {
				for range 9 {
					if r, err := client.Get(t.Context(), depth); err != nil {
						t.Fatal(err)
					} else {
						r.Release()
					}
				}
			}
			e.Break()
			time.Sleep(time.Second)
			e.Connect = c.connect
			e.answer = func(int, int, string) fake.Answer { return fake.Answer{Status: 200, Delay: c.delay} }
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			time.AfterFunc(time.Second, func() {
				if c.closed {
					client.Close()
				} else {
					cancel()
				}
			})
			begin := time.Now()
			var err error
			for err == nil && time.Since(begin) < 10*time.Second {
				var r *rscl.Response
				if r, err = client.Get(ctx, depth); err == nil {
					r.Release()
				}
			}
			if took := time.Since(begin); err != c.want || took > 1100*time.Millisecond {
				t.Errorf("%s: %v after %v", c.name, err, took)
			}
			client.Close()
			if _, err := client.Get(t.Context(), depth); err != ErrClosed {
				t.Errorf("%s: after Close: %v", c.name, err)
			}
			time.Sleep(time.Minute) // let the server go
		})
	}
	bubble(t, func(t *testing.T) {
		e := &exchange{answer: func(int, int, string) fake.Answer { return fake.Answer{Status: 200, Delay: 3 * time.Second} }}
		c, _ := start(t, e)
		defer c.Close()
		open(t, c)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		begin := time.Now()
		if _, err := c.Get(ctx, depth); err != context.DeadlineExceeded || time.Since(begin) != time.Second {
			t.Errorf("a deadline: %v after %v", err, time.Since(begin))
		}
		place := c.place(depth)
		for range cap(place) { // all places are taken
			place <- struct{}{}
		}
		ctx, cancel = context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, err := c.Get(ctx, depth); err != context.DeadlineExceeded {
			t.Errorf("no place: %v", err)
		}
		for range cap(place) {
			<-place
		}
		time.Sleep(time.Minute)
	})
}

// TestAway: the exchange cannot be reached.
func TestAway(t *testing.T) {
	bubble(t, func(t *testing.T) {
		e := &exchange{}
		e.Refuse = func(conn int) bool { return conn > 0 }
		c, l := start(t, e)
		defer c.Close()
		open(t, c)
		e.Break()
		synctest.Wait()
		_, err := c.Get(t.Context(), depth)
		if _, ok := errors.AsType[*wire.TransportError](err); !ok || e.Conns() != 3 || l.count(`msg="cannot connect"`) != 1 {
			t.Errorf("%v, %d connections, log: %s", err, e.Conns(), l.b.String())
		}
	})
}

var (
	firstSeed = flag.Uint64("first", 0, "the first seed of TestChaos")
	seeds     = flag.Uint64("seeds", 40, "how many seeds TestChaos tries")
)

// TestChaos: replies are late, broken and refused at random. Every request has
// an outcome in time, the limit holds, and connections do not pile up.
func TestChaos(t *testing.T) {
	for seed := *firstSeed; seed < *firstSeed+*seeds; seed++ {
		bubble(t, func(t *testing.T) {
			r := rand.New(rand.NewPCG(seed, 4))
			e := &exchange{}
			e.Refuse = func(conn int) bool { return conn > 0 && conn%7 == 0 }
			first := true
			e.answer = func(int, int, string) fake.Answer { // under e.mu
				if first {
					first = false
					return fake.Answer{Status: 200}
				}
				a := fake.Answer{Status: 200, Delay: r.N(400 * time.Millisecond)}
				switch r.IntN(12) {
				case 0:
					a.Status = 0
				case 1:
					a.Status = 502
				case 2:
					a.Status = 400
				case 3:
					a.Delay = 20 * time.Second
				case 4:
					a.Close = true
				}
				return a
			}
			// By turns one request of the main pool at a time and ten.
			text, workers, most := limits, []string{"depth", "depth", "rate", "stats", "ticker", "extra"}, 5
			if seed%2 == 1 {
				text, most = several, 14
				workers = append(workers, slices.Repeat([]string{"depth"}, 14)...)
			}
			c, _ := startWith(t, e, text)
			open(t, c)
			var good, bad atomic.Int32
			var wg sync.WaitGroup
			for i, name := range workers {
				r := rand.New(rand.NewPCG(seed, 100+uint64(i)))
				wg.Go(func() {
					for range 40 {
						ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
						begin := time.Now()
						x, err := c.Get(ctx, Request{Name: name, Path: "/" + name})
						cancel()
						if time.Since(begin) > 90*time.Second {
							t.Errorf("seed %d: %v", seed, time.Since(begin))
						}
						if err == nil {
							good.Add(1)
							x.Release()
						} else {
							bad.Add(1)
							_, transport := errors.AsType[*wire.TransportError](err)
							_, refused := errors.AsType[*wire.Error](err)
							if !transport && !refused && err != pool.ErrExhausted && err != context.DeadlineExceeded {
								t.Errorf("seed %d: %v", seed, err)
							}
						}
						time.Sleep(r.N(2 * time.Second))
					}
				})
			}
			wg.Wait()
			time.Sleep(time.Minute) // let the server go
			if good.Load() < 160 {
				t.Errorf("seed %d: only %d of 240 went through", seed, good.Load())
			}
			e.mu.Lock()
			defer e.mu.Unlock()
			for minute, used := range e.used {
				if used > 100 {
					t.Errorf("seed %d: %d of 100 used in minute %d", seed, used, minute)
				}
			}
			c.mu.Lock()
			if len(c.all) > most || len(c.idle) != len(c.all) {
				t.Errorf("seed %d: %d connections, %d idle", seed, len(c.all), len(c.idle))
			}
			c.mu.Unlock()
			c.Close()
		})
	}
}
