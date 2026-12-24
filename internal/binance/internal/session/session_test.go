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

package session

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/wscl"

	"github.com/pequin/exmd/internal/binance/internal/fake"
	"github.com/pequin/exmd/internal/binance/internal/pool"
)

const (
	weights = `{"stream": {"dial": {"charges": [{"pool": "handshake", "connections": 1}]}}, "other": {"dial": {"charges": [{"pool": "handshake", "connections": 1}]}}}`
	limits  = `{"pools": {"handshake": {"usage": "none", "fixed": true, "parallel": 8, "windows": [{"kind": "connections", "every": "5m", "limit": 300, "sliding": true}]}},
		"hosts": {"stream": {"socket": {"messages": 5, "every": "1s", "streams": 1024, "request": 2000, "load": 100000, "lifetime": "24h"}}, "other": {"socket": {"messages": 5, "every": "1s", "streams": 1024, "request": 2000, "load": 100000, "lifetime": "24h"}}}}`
)

// feed is an owner that takes a stream of numbers, as those of trades. It says
// "sub" and is ready at the answer "ok".
type feed struct {
	t      *testing.T
	inside atomic.Int32

	mu      sync.Mutex
	opened  []*Conn
	last    int
	got     int
	double  int
	gaps    int
	closed  []error
	slow    time.Duration
	onText  func(c *Conn, text string) // instead of all that
	pending map[*Conn]bool             // open, not closed
}

// enter begins a call that takes the given time. The mutex is not held over it:
// a goroutine that waits for a mutex stops the time of a bubble.
func (f *feed) enter(takes time.Duration) func() {
	if f.inside.Add(1) != 1 {
		f.t.Error("two calls at a time")
	}
	time.Sleep(takes)
	f.mu.Lock()
	return func() { f.mu.Unlock(); f.inside.Add(-1) }
}

func (f *feed) Opened(c *Conn) {
	defer f.enter(0)()
	f.opened = append(f.opened, c)
	if f.pending == nil {
		f.pending = map[*Conn]bool{}
	}
	f.pending[c] = true
	c.Send([]byte("sub"))
}

func (f *feed) Message(c *Conn, msg []byte) {
	defer f.enter(f.slow)()
	if !f.pending[c] {
		f.t.Error("a message of a connection that is not open")
	}
	text := string(msg)
	if f.onText != nil {
		f.onText(c, text)
		return
	}
	if text == "ok" {
		c.Ready()
		return
	}
	n, err := strconv.Atoi(text)
	if err != nil {
		f.t.Error(err)
	}
	switch {
	case f.last > 0 && n <= f.last:
		f.double++
		return
	case f.last > 0 && n > f.last+1:
		f.gaps++
	}
	f.last = n
	f.got++
}

func (f *feed) Closed(c *Conn, err error) {
	defer f.enter(0)()
	if !f.pending[c] {
		f.t.Error("closed twice, or without having been open")
	}
	delete(f.pending, c)
	f.closed = append(f.closed, err)
}

// conn returns the i-th connection there was.
func (f *feed) conn(i int) *Conn {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.opened[i]
}

func (f *feed) see(look func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	look()
}

type logs struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logs) count(event string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Count(l.b.String(), "msg="+event)
}

func start(t *testing.T, server *fake.WebSocket, f *feed) (*Session, *logs) {
	t.Helper()
	return startWith(t, server, f, func(*Config, *string) {})
}

func startWith(t *testing.T, server *fake.WebSocket, f *feed, change func(cfg *Config, limits *string)) (*Session, *logs) {
	t.Helper()
	l := &logs{}
	log := slog.New(slog.NewTextHandler(l, nil))
	limits := limits
	cfg := Config{Host: "stream", URL: "ws://exchange", Log: log, Options: []wscl.Option{wscl.NetDialer(server.Dial)}}
	change(&cfg, &limits)
	set, err := pool.Open(pool.Config{Weights: []byte(weights), Limits: []byte(limits), Log: log})
	if err != nil {
		t.Fatal(err)
	}
	f.t = t
	cfg.Set = set
	return Open(cfg, f), l
}

// numbers makes the server send a number every step to all who have said
// "sub", the same to everybody, until stop.
func numbers(server *fake.WebSocket, step time.Duration) (stop func()) {
	var mu sync.Mutex
	in := map[*fake.Conn]bool{}
	server.Message = func(c *fake.Conn, msg []byte) {
		mu.Lock()
		defer mu.Unlock()
		in[c] = true
		c.Send("ok")
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for n := 1; ; n++ {
			select {
			case <-time.After(step):
			case <-done:
				return
			}
			mu.Lock()
			for c := range in {
				c.Send(strconv.Itoa(n))
			}
			mu.Unlock()
		}
	})
	return func() { close(done); wg.Wait() }
}

// TestLifetime: connections are replaced before the exchange closes them, and
// nothing is lost.
func TestLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := &fake.WebSocket{Handshake: 300 * time.Millisecond}
		stop := numbers(server, 5*time.Second)
		f := &feed{}
		s, l := startWith(t, server, f, func(_ *Config, limits *string) { *limits = strings.Replace(*limits, "24h", "4h", 1) })
		begin := time.Now()
		time.Sleep(15 * time.Hour)
		s.Close()
		stop()
		if n := len(server.Attempts()); n != 4 || l.count("replacing") != n-1 || l.count(`"connection lost"`) != 0 {
			t.Errorf("%d connections in 15 hours, log: %s", n, l.b.String())
		}
		for i, at := range server.Attempts()[1:] {
			if age := at.Sub(server.Attempts()[i]); age < 3*time.Hour+44*time.Minute || age > 3*time.Hour+56*time.Minute {
				t.Errorf("replaced after %v", age)
			}
		}
		if f.gaps > 0 || f.got < int(time.Since(begin).Seconds())/5-5 {
			t.Errorf("%d numbers, %d gaps", f.got, f.gaps)
		}
		for i, err := range f.closed {
			if want := map[bool]error{false: ErrReplaced, true: ErrClosed}[i == len(f.closed)-1]; err != want {
				t.Errorf("closed %d: %v", i, err)
			}
		}
	})
}

// TestReplaceLate: the connection that is replaced is behind by seconds. It is
// not let go until it has brought all that the new one has not.
func TestReplaceLate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := &fake.WebSocket{Handshake: 300 * time.Millisecond}
		stop := numbers(server, 10*time.Millisecond)
		defer stop()
		var late atomic.Int32 // what an old connection has brought at the end
		f := &feed{}
		f.onText = func(c *Conn, text string) {
			if text == "ok" {
				c.Ready()
				return
			}
			n, _ := strconv.Atoi(text)
			if c == f.opened[0] {
				late.Store(int32(n))
			} else if f.last == 0 {
				f.last = n // the first one of the new connection
			}
		}
		s, _ := start(t, server, f)
		defer s.Close()
		time.Sleep(5 * time.Second)
		if d := f.conn(0).Behind(); d > 0 {
			t.Errorf("behind by %v", d)
		}
		server.Last().Lag(3 * time.Second)
		time.Sleep(5 * time.Second)
		if d := f.conn(0).Behind(); d < 2500*time.Millisecond || d > 3*time.Second {
			t.Errorf("behind by %v, not 3 s", d)
		}
		f.conn(0).Replace("test")
		time.Sleep(20 * time.Second)
		f.see(func() {
			if len(f.closed) != 1 || f.closed[0] != ErrReplaced || int(late.Load()) < f.last {
				t.Errorf("closed %v, the old one has brought up to %d, the new one from %d on", f.closed, late.Load(), f.last)
			}
		})
	})
}

// TestSettled: a connection says that all has come up to a moment when it has.
func TestSettled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := &fake.WebSocket{Message: func(c *fake.Conn, _ []byte) { c.Send("ok") }}
		f := &feed{}
		s, _ := start(t, server, f)
		defer s.Close()
		time.Sleep(10 * time.Second)
		for _, lag := range []time.Duration{0, 200 * time.Millisecond, 2 * time.Second, 0} {
			server.Last().Lag(lag)
			time.Sleep(3 * time.Second)
			c, from := f.conn(0), time.Now()
			if !c.Settled(from.Add(-lag - 2*time.Second - 2*skew)) {
				t.Errorf("lag %v: not even up to 2 s before", lag)
			}
			for !c.Settled(from) {
				time.Sleep(10 * time.Millisecond)
			}
			if took := time.Since(from); took < lag+skew || took > 2*lag+2*time.Second {
				t.Errorf("lag %v: settled after %v", lag, took)
			}
		}
		if len(server.Attempts()) != 1 {
			t.Error("another connection")
		}
	})
}

// TestPermit: there is no attempt without a permit, the owner of the permit
// learns whether it is for a replacement, and it gets every permit back once.
func TestPermit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := &fake.WebSocket{Accept: func(n int) (int, http.Header, string) {
			if n == 1 {
				return 0, nil, ""
			}
			return 101, nil, ""
		}}
		stop := numbers(server, time.Second)
		defer stop()
		var mu sync.Mutex
		var asked []bool
		out := 0
		f := &feed{}
		s, _ := startWith(t, server, f, func(cfg *Config, _ *string) {
			cfg.Permit = func(ctx context.Context, replacing bool) (func(), error) {
				select {
				case <-time.After(10 * time.Second):
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				mu.Lock()
				defer mu.Unlock()
				asked = append(asked, replacing)
				if len(asked) == 2 {
					return nil, errors.New("not now")
				}
				out++
				return func() { mu.Lock(); defer mu.Unlock(); out-- }, nil
			}
		})
		look := func(when string, attempts, given int, want ...bool) {
			t.Helper()
			mu.Lock()
			defer mu.Unlock()
			if n := len(server.Attempts()); n != attempts || out != given || !slices.Equal(asked, want) {
				t.Errorf("%s: %d attempts, %d permits out, asked %v", when, n, out, asked)
			}
		}
		time.Sleep(9 * time.Second)
		look("waiting", 0, 0)
		time.Sleep(3 * time.Second)
		look("open", 1, 0, false)
		server.Last().Break()
		time.Sleep(time.Minute)
		look("open again", 3, 0, false, false, false, false)
		f.conn(1).Replace("test")
		time.Sleep(20 * time.Second)
		look("replaced", 4, 0, false, false, false, false, true)
		f.conn(2).Replace("test")
		time.Sleep(5 * time.Second)
		s.Close()
		look("closed", 4, 0, false, false, false, false, true)
	})
}

// TestPermitBack: a connection that breaks before it is Ready gives its permit
// back, too.
func TestPermitBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := &fake.WebSocket{} // it never says ok
		var out atomic.Int32
		s, _ := startWith(t, server, &feed{}, func(cfg *Config, _ *string) {
			cfg.Permit = func(context.Context, bool) (func(), error) {
				out.Add(1)
				return func() { out.Add(-1) }, nil
			}
		})
		defer s.Close()
		time.Sleep(time.Second)
		if n := out.Load(); n != 1 {
			t.Errorf("%d permits are out while it gets ready", n)
		}
		server.Last().Break()
		time.Sleep(100 * time.Millisecond)
		if n := out.Load(); n != 0 {
			t.Errorf("%d permits are out after the break", n)
		}
	})
}

// TestPingAtOnce: the exchange sends a Ping before we know that we are
// connected. It is here for the race detector.
func TestPingAtOnce(t *testing.T) {
	for range 50 {
		synctest.Test(t, func(t *testing.T) {
			server := &fake.WebSocket{Opened: func(c *fake.Conn) { c.Ping(); c.Ping() }}
			s, _ := start(t, server, &feed{t: t})
			time.Sleep(time.Second)
			s.Close()
		})
	}
}

// TestReplace: the owner asks for another connection; both bring data until
// the new one is ready.
func TestReplace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := &fake.WebSocket{Handshake: 300 * time.Millisecond}
		stop := numbers(server, 10*time.Millisecond)
		defer stop()
		f := &feed{}
		s, _ := start(t, server, f)
		defer s.Close()
		time.Sleep(5 * time.Second)
		for i := range 5 {
			var c *Conn
			f.see(func() { c = f.opened[len(f.opened)-1] })
			c.Replace("test")
			c.Replace("twice is once")
			time.Sleep(5 * time.Second)
			f.see(func() {
				if f.gaps > 0 || len(f.opened) != i+2 || len(f.closed) != i+1 || f.closed[i] != ErrReplaced {
					t.Errorf("%d: %d gaps, %d open, closed %v", i, f.gaps, len(f.opened), f.closed)
				}
			})
			c.Replace("it is gone") // does nothing
		}
	})
}

// TestReplaceFails: the next connection does not get ready, breaks or is
// refused; the current one goes on until one works.
func TestReplaceFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := &fake.WebSocket{Accept: func(n int) (int, http.Header, string) {
			switch n {
			case 1:
				return 0, nil, ""
			case 2:
				return 503, nil, "<html>"
			}
			return 101, nil, ""
		}}
		stop := numbers(server, 100*time.Millisecond)
		defer stop()
		answer := server.Message
		server.Message = func(c *fake.Conn, msg []byte) {
			switch c.N {
			case 1: // never answers
			case 2:
				c.Break()
			default:
				answer(c, msg)
			}
		}
		f := &feed{}
		s, l := start(t, server, f)
		defer s.Close()
		time.Sleep(5 * time.Second)
		f.conn(0).Replace("test")
		time.Sleep(2 * time.Minute)
		f.see(func() {
			if f.gaps > 0 || len(f.closed) != 3 || f.closed[0] != ErrNotReady || f.closed[2] != ErrReplaced || !errors.Is(f.closed[1], wscl.ErrConnectionLost) {
				t.Errorf("%d gaps, closed %v", f.gaps, f.closed)
			}
		})
		if l.count("refused") != 1 || l.count(`"cannot connect"`) != 1 || l.count(`"connection lost"`) != 2 || l.count(`"connection lost" host=stream reason="not ready"`) != 1 || l.count(`"connection lost" host=stream reason=broken`) != 1 || l.count("replacing") != 1 {
			t.Errorf("log: %s", l.b.String())
		}
	})
}

// homes is a server with two addresses, /home and /other, of which either may
// refuse.
type homes struct {
	fake.WebSocket
	down sync.Map // by the host of the address
}

func (h *homes) dial(ctx context.Context, network, address string) (net.Conn, error) {
	host, _, _ := strings.Cut(address, ":")
	if _, down := h.down.Load(host); down {
		return nil, errors.New("no route")
	}
	return h.Dial(ctx, network, address)
}

func (h *homes) start(t *testing.T, f *feed) (*Session, *logs) {
	return startWith(t, &h.WebSocket, f, func(cfg *Config, _ *string) {
		cfg.URL, cfg.Other = "ws://home/home", Address{"other", "ws://other/other"}
		cfg.Options = []wscl.Option{wscl.NetDialer(h.dial)}
	})
}

// at tells where the connections are that are open.
func (h *homes) at() string {
	var all []string
	for _, c := range h.Conns() {
		if c.Alive() {
			all = append(all, c.URL)
		}
	}
	return strings.Join(all, " ")
}

// TestOther: when an address does not work, the session goes to the other one.
// Every hour it tries to come back, and nothing is missing meanwhile.
func TestOther(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &homes{}
		defer numbers(&h.WebSocket, time.Second)()
		f := &feed{}
		s, l := h.start(t, f)
		defer s.Close()
		want := func(when, at string, connections int) {
			t.Helper()
			if got, n := h.at(), len(h.Conns()); got != at || n != connections {
				t.Errorf("%s: at %q, %d connections, want %q, %d", when, got, n, at, connections)
			}
		}
		time.Sleep(10 * time.Minute)
		want("at first", "/home", 1)
		h.down.Store("home", true)
		h.Last().Break()
		time.Sleep(5 * time.Second)
		want("home is down", "/other", 2)
		if l.count(`"cannot connect" host=stream`) != 1 || l.count("connected host=other") != 1 {
			t.Errorf("the log: %s", l.b.String())
		}
		f.see(func() { f.gaps = 0 })
		time.Sleep(59 * time.Minute)
		want("within an hour", "/other", 2)
		time.Sleep(2 * time.Minute)
		want("still down", "/other", 3)
		h.down.Delete("home")
		time.Sleep(time.Hour)
		want("up again", "/home", 4)
		time.Sleep(15 * time.Hour)
		want("and stays", "/home", 4)

		// Both are down, and then the other one only.
		h.down.Store("home", true)
		h.down.Store("other", true)
		h.Last().Break()
		time.Sleep(10 * time.Minute)
		want("both are down", "", 4)
		h.down.Delete("home")
		time.Sleep(time.Minute)
		want("home is back", "/home", 5)
		f.see(func() {
			if f.gaps != 1 {
				t.Errorf("%d gaps, want that of both", f.gaps)
			}
		})
	})
}

// TestOtherYoung: an address that lets us in and does not keep us does not work
// either.
func TestOtherYoung(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &homes{}
		defer numbers(&h.WebSocket, time.Second)()
		answer := h.Message
		h.Message = func(c *fake.Conn, msg []byte) {
			if c.URL == "/home" {
				c.Shut(1001)
				return
			}
			answer(c, msg)
		}
		f := &feed{}
		s, _ := h.start(t, f)
		defer s.Close()
		time.Sleep(time.Minute)
		if h.at() != "/other" || len(h.Conns()) != 2 {
			t.Errorf("at %q after %d connections", h.at(), len(h.Conns()))
		}
		time.Sleep(time.Hour)
		if h.at() != "/other" || len(h.Conns()) != 4 {
			t.Errorf("an hour later at %q after %d connections", h.at(), len(h.Conns()))
		}
		f.see(func() {
			if f.gaps > 0 {
				t.Errorf("%d gaps", f.gaps)
			}
		})
	})
}

// TestElsewhere: the owner does not want an address. It is not tried again
// before the connection to the other one has lived its life.
func TestElsewhere(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &homes{}
		defer numbers(&h.WebSocket, time.Second)()
		f := &feed{}
		s, l := h.start(t, f)
		defer s.Close()
		time.Sleep(time.Minute)
		f.conn(0).Elsewhere("mute")
		time.Sleep(time.Minute)
		if h.at() != "/other" || l.count("replacing host=stream why=mute") != 1 {
			t.Errorf("at %q: %s", h.at(), l.b.String())
		}
		time.Sleep(22 * time.Hour)
		if h.at() != "/other" || len(h.Conns()) != 2 {
			t.Errorf("at %q after %d connections", h.at(), len(h.Conns()))
		}
		time.Sleep(3 * time.Hour)
		if h.at() != "/home" {
			t.Errorf("a day later at %q", h.at())
		}
		// From the other one back home, though it is not time yet.
		f.conn(len(h.Conns()) - 1).Elsewhere("mute")
		time.Sleep(time.Minute)
		f.conn(len(h.Conns()) - 1).Elsewhere("mute")
		time.Sleep(time.Minute)
		if h.at() != "/home" {
			t.Errorf("there and back: %q", h.at())
		}
		f.see(func() {
			if f.gaps > 0 {
				t.Errorf("%d gaps", f.gaps)
			}
		})
	})
}

// TestReplaceBroken: the current connection breaks while the next one is on
// its way. The next one takes its place at once.
func TestReplaceBroken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := &fake.WebSocket{Handshake: time.Second}
		stop := numbers(server, 100*time.Millisecond)
		defer stop()
		f := &feed{}
		s, _ := start(t, server, f)
		defer s.Close()
		time.Sleep(5 * time.Second)
		f.conn(0).Replace("test")
		time.Sleep(500 * time.Millisecond)
		server.Last().Break()
		time.Sleep(5 * time.Second)
		f.see(func() {
			if len(f.opened) != 2 || len(f.closed) != 1 || f.gaps != 1 {
				t.Errorf("%d open, closed %v, %d gaps", len(f.opened), f.closed, f.gaps)
			}
		})
		// It counts as current: it can be replaced in turn.
		f.conn(1).Replace("test")
		time.Sleep(5 * time.Second)
		f.see(func() {
			if len(f.opened) != 3 || f.closed[1] != ErrReplaced {
				t.Errorf("%d open, closed %v", len(f.opened), f.closed)
			}
		})
	})
}

// TestSilent: a cable is cut. A quiet connection that answers Ping is fine.
func TestSilent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := &fake.WebSocket{Message: func(c *fake.Conn, _ []byte) { c.Send("ok") }}
		f := &feed{}
		s, l := start(t, server, f)
		defer s.Close()
		time.Sleep(time.Hour)
		if n := len(server.Attempts()); n != 1 {
			t.Fatalf("%d connections in a quiet hour", n)
		}
		if _, pings := server.Last().Texts(); pings < 3400 || pings > 3600 {
			t.Errorf("%d Pings in a quiet hour", pings)
		}
		cut := time.Now()
		server.Last().Mute()
		for len(server.Attempts()) == 1 {
			time.Sleep(100 * time.Millisecond)
		}
		if took := time.Since(cut); took > 12*time.Second {
			t.Errorf("found out after %v", took)
		}
		time.Sleep(time.Second)
		f.see(func() {
			if len(f.closed) != 1 || f.closed[0] != ErrSilent || len(f.opened) != 2 {
				t.Errorf("closed %v", f.closed)
			}
		})
		server.Last().Break()
		time.Sleep(time.Second)
		server.Last().Shut(1001)
		time.Sleep(10 * time.Second)
		f.conn(3).Fail(errors.New("no use"))
		time.Sleep(10 * time.Second)
		// All within a minute, and yet none of them hides another.
		for _, reason := range []string{"silent", "broken", `"closed by the exchange"`, `"given up"`} {
			if l.count(`"connection lost" host=stream reason=`+reason) != 1 {
				t.Errorf("%s: log: %s", reason, l.b.String())
			}
		}
	})
}

// TestSlowOwner: an owner that takes a minute over a message is not silence of
// the exchange, on this connection and on the other.
func TestSlowOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := &fake.WebSocket{Message: func(c *fake.Conn, _ []byte) { c.Send("ok") }}
		f := &feed{slow: time.Minute}
		f.onText = func(c *Conn, text string) {
			if text == "ok" {
				c.Ready()
			}
		}
		s, _ := start(t, server, f)
		// The answer itself takes the minute, which is too long to get ready.
		time.Sleep(10 * time.Second)
		f.conn(0).Ready()
		time.Sleep(10 * time.Minute)
		f.conn(0).Replace("test")
		time.Sleep(time.Second)
		f.conn(1).Ready()
		time.Sleep(10 * time.Minute)
		if n := len(server.Attempts()); n != 2 {
			t.Errorf("%d connections", n)
		}
		s.Close()
		if f.closed[0] != ErrReplaced || f.closed[1] != ErrClosed {
			t.Errorf("closed %v", f.closed)
		}
	})
}

// TestBackoff: attempts become rare while the exchange is away, and a
// connection that has lived for good starts anew at once.
func TestBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := &fake.WebSocket{Accept: func(n int) (int, http.Header, string) {
			if n < 20 {
				return 0, nil, ""
			}
			return 101, nil, ""
		}}
		server.Message = func(c *fake.Conn, _ []byte) { c.Send("ok") }
		f := &feed{}
		s, l := start(t, server, f)
		defer s.Close()
		time.Sleep(20 * time.Minute)
		at := server.Attempts()
		if len(at) != 21 {
			t.Fatalf("%d attempts", len(at))
		}
		for i := range 20 {
			most := min(time.Second<<min(i, 10), maxDelay)
			if d := at[i+1].Sub(at[i]); d < most/2 || d > most {
				t.Errorf("pause %d is %v, want up to %v", i, d, most)
			}
		}
		if n := l.count(`"cannot connect"`); n < 5 || n > 9 {
			t.Errorf("%d records of 20 failures in 8 minutes", n)
		}

		server.Last().Break()
		synctest.Wait()
		time.Sleep(time.Millisecond)
		if at := server.Attempts(); len(at) != 22 {
			t.Error("a good connection does not start anew at once")
		}
		// But if it breaks again and again, it does not hurry.
		before := len(server.Attempts())
		for range 600 {
			time.Sleep(time.Second)
			if c := server.Last(); c.Alive() {
				c.Break()
			}
		}
		if n := len(server.Attempts()) - before; n > 40 {
			t.Errorf("%d attempts in 10 minutes", n)
		}
	})
}

// TestBan: a ban at the handshake is waited out to the end.
func TestBan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := &fake.WebSocket{Accept: func(n int) (int, http.Header, string) {
			if n == 0 {
				return 418, http.Header{"Retry-After": {"7200"}}, `{"code":-1003,"msg":"Way too many requests; IP banned."}`
			}
			return 101, nil, ""
		}}
		server.Message = func(c *fake.Conn, _ []byte) { c.Send("ok") }
		f := &feed{}
		s, l := start(t, server, f)
		defer s.Close()
		time.Sleep(3 * time.Hour)
		at := server.Attempts()
		if len(at) != 2 {
			t.Fatalf("%d attempts", len(at))
		}
		if d := at[1].Sub(at[0]); d < 2*time.Hour || d > 2*time.Hour+5*time.Second {
			t.Errorf("the next attempt after %v", d)
		}
		if l.count("banned") != 1 || l.count("refused") != 0 {
			t.Errorf("log: %s", l.b.String())
		}
	})
}

// TestSend: what the owner sends goes in order, no faster than the exchange
// allows, and does not go over to the next connection.
func TestSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		got := map[int][]string{}
		server := &fake.WebSocket{Message: func(c *fake.Conn, msg []byte) {
			mu.Lock()
			defer mu.Unlock()
			got[c.N] = append(got[c.N], string(msg))
			c.Send("ok")
		}}
		f := &feed{}
		s, _ := start(t, server, f)
		defer s.Close()
		time.Sleep(time.Second)
		for i := range 20 {
			f.conn(0).Send(fmt.Append(nil, i))
		}
		time.Sleep(5 * time.Second)
		server.Last().Break()
		time.Sleep(time.Minute)
		f.conn(0).Send([]byte("nobody hears it"))
		f.conn(0).Ready()
		f.conn(0).Fail(errors.New("late"))
		time.Sleep(time.Minute)
		mu.Lock()
		defer mu.Unlock()
		if a, b := strings.Join(got[0], " "), strings.Join(got[1], " "); !strings.HasPrefix(a, "sub 0 1 2 3 4 5") || len(got[0]) > 10 || b != "sub" {
			t.Errorf("%q, then %q", a, b)
		}
		texts, _ := server.Conns()[0].Texts()
		for i := range texts[1:] {
			if d := texts[i+1].Sub(texts[i]); d < 666*time.Millisecond {
				t.Errorf("%v between messages", d)
			}
		}
	})
}

// TestPingsWait: Pings do not take the turns of the messages of the owner.
func TestPingsWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := &fake.WebSocket{Message: func(c *fake.Conn, _ []byte) { c.Send("ok") }}
		f := &feed{}
		s, _ := start(t, server, f)
		defer s.Close()
		time.Sleep(2 * time.Second)
		for i := range 15 {
			f.conn(0).Send(fmt.Append(nil, i))
		}
		time.Sleep(11 * time.Second) // 15 messages take 10 seconds
		if texts, _ := server.Last().Texts(); len(texts) != 16 {
			t.Errorf("only %d messages have gone out", len(texts))
		}
	})
}

// TestFail: the owner finds that a connection is of no use.
func TestFail(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bad := errors.New("not what was asked for")
		server := &fake.WebSocket{Message: func(c *fake.Conn, _ []byte) { c.Send("ok") }}
		f := &feed{}
		f.onText = func(c *Conn, _ string) {
			if len(f.opened) == 1 {
				c.Fail(bad) // from inside a call
				return
			}
			c.Ready()
		}
		s, _ := start(t, server, f)
		time.Sleep(time.Minute)
		s.Close()
		if len(f.opened) != 2 || f.closed[0] != bad || f.closed[1] != ErrClosed {
			t.Errorf("%d open, closed %v", len(f.opened), f.closed)
		}
	})
}

// TestOpenedFirst: the exchange may talk as soon as it lets us in, but the owner
// hears of the connection first.
func TestOpenedFirst(t *testing.T) {
	for range 200 {
		synctest.Test(t, func(t *testing.T) {
			server := &fake.WebSocket{Opened: func(c *fake.Conn) { c.Send("ok") }}
			f := &feed{}
			s, _ := start(t, server, f)
			time.Sleep(time.Second)
			s.Close()
			if len(f.opened) != 1 {
				t.Errorf("%d connections", len(f.opened))
			}
		})
	}
}

// TestClose: Close ends the session whatever it is doing, soon, and the owner
// hears nothing after it.
func TestClose(t *testing.T) {
	for _, c := range []struct {
		name   string
		server *fake.WebSocket
		after  time.Duration
		first  func(f *feed)
	}{
		{"at once", &fake.WebSocket{}, 0, nil},
		{"during the handshake", &fake.WebSocket{Handshake: 5 * time.Second}, time.Second, nil},
		{"open", &fake.WebSocket{}, 5 * time.Second, nil},
		{"during a pause", &fake.WebSocket{Accept: func(int) (int, http.Header, string) { return 0, nil, "" }}, 2 * time.Minute, nil},
		{"during a ban", &fake.WebSocket{Accept: func(int) (int, http.Header, string) { return 418, nil, "" }}, 10 * time.Second, nil},
		{"while the next one connects", &fake.WebSocket{Handshake: 2 * time.Second}, time.Second, func(f *feed) { f.conn(0).Replace("test") }},
		{"while the next one gets ready", &fake.WebSocket{}, time.Second, func(f *feed) { f.conn(0).Replace("test") }},
	} {
		synctest.Test(t, func(t *testing.T) {
			f := &feed{onText: func(*Conn, string) {}}
			s, _ := start(t, c.server, f)
			if c.first != nil {
				time.Sleep(5 * time.Second)
				c.first(f)
			}
			time.Sleep(c.after)
			begin := time.Now()
			s.Close()
			if took := time.Since(begin); took > time.Second {
				t.Errorf("%s: takes %v", c.name, took)
			}
			f.see(func() {
				if len(f.pending) > 0 || len(f.closed) != len(f.opened) {
					t.Errorf("%s: %d open, %d closed", c.name, len(f.opened), len(f.closed))
				}
				f.pending = nil // a call now would be an error
			})
			attempts := len(c.server.Attempts())
			time.Sleep(time.Hour)
			if len(c.server.Attempts()) != attempts {
				t.Errorf("%s: goes on after Close", c.name)
			}
			s.Close()
		})
	}
}

var (
	firstSeed = flag.Uint64("first", 0, "the first seed of TestChaos")
	seeds     = flag.Uint64("seeds", 40, "how many seeds TestChaos tries")
)

// TestChaos: connections break, go silent, are refused and replaced at random.
// After all that there is data again, and every loss has a break to blame.
func TestChaos(t *testing.T) {
	for seed := *firstSeed; seed < *firstSeed+*seeds; seed++ {
		t.Run("", func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) { chaos(t, seed) })
		})
	}
}

func chaos(t *testing.T, seed uint64) {
	r := rand.New(rand.NewPCG(seed, 3))
	var mu sync.Mutex
	luck := rand.New(rand.NewPCG(seed, 5)) // of the server
	chance := func(n int) bool { mu.Lock(); defer mu.Unlock(); return luck.IntN(n) == 0 }
	var calm atomic.Bool
	server := &fake.WebSocket{Handshake: r.N(2 * time.Second), Accept: func(int) (int, http.Header, string) {
		switch {
		case calm.Load():
		case chance(6):
			return 0, nil, ""
		case chance(10):
			return 503, nil, ""
		}
		return 101, nil, ""
	}}
	stop := numbers(server, 500*time.Millisecond)
	answer := server.Message
	server.Message = func(c *fake.Conn, msg []byte) {
		if calm.Load() || !chance(8) { // or it never gets ready
			answer(c, msg)
		}
	}
	f := &feed{}
	s, _ := start(t, server, f)
	breaks := 0
	for range 40 {
		time.Sleep(time.Duration(r.Int64N(int64(40 * time.Second))))
		all := server.Conns()
		if len(all) == 0 {
			continue
		}
		c := all[max(0, len(all)-1-r.IntN(2))]
		switch what := r.IntN(6); {
		case what < 3:
			f.see(func() {
				if len(f.opened) > 0 {
					f.opened[len(f.opened)-1].Replace("chaos")
				}
			})
		case what == 3 && c.Alive():
			breaks++
			c.Break()
		case what == 4 && c.Alive():
			breaks++
			c.Mute()
		case what == 5 && c.Alive():
			breaks++
			c.Shut(1001)
		}
	}
	calm.Store(true)
	time.Sleep(3 * time.Minute)
	var before int
	f.see(func() {
		before = f.got
		if f.gaps > breaks {
			t.Errorf("seed %d: %d gaps of %d breaks", seed, f.gaps, breaks)
		}
		if len(f.pending) != 1 {
			t.Errorf("seed %d: %d connections are open in the end", seed, len(f.pending))
		}
	})
	time.Sleep(10 * time.Second)
	f.see(func() {
		if n := f.got - before; n < 19 || n > 21 {
			t.Errorf("seed %d: %d numbers in the last 10 s, want 20", seed, n)
		}
	})
	s.Close()
	stop()
}
