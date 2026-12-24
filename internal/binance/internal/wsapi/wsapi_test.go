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
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/wscl"

	"github.com/pequin/exmd/internal/binance/internal/fake"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/wire"
)

const (
	weights = `{"api": {
		"dial": {"service": true, "charges": [{"pool": "handshake", "connections": 1}, {"pool": "query", "weight": 5}]},
		"time": {"pool": "query", "weight": 1, "service": true},
		"echo": {"pool": "query", "weight": 2}
	}}`
	limits = `{"pools": {
		"query": {"usage": "reply", "parallel": 10, "windows": [{"kind": "weight", "every": "1m", "limit": 2400}]},
		"handshake": {"usage": "none", "fixed": true, "parallel": 8, "windows": [{"kind": "connections", "every": "5m", "limit": 300, "sliding": true}]}
	}, "hosts": {"api": {"tells": {"weight": "query"}, "socket": {"lifetime": "24h"}}}}`
)

var (
	firstSeed = flag.Uint64("first", 0, "the first seed of TestChaos")
	seeds     = flag.Uint64("seeds", 15, "how many seeds TestChaos tries")
)

// query is a request as the exchange sees it.
type query struct {
	ID     int64          `json:"id"`
	Method string         `json:"method"`
	Params map[string]int `json:"params"`

	conn *fake.Conn
	at   time.Time
}

// exchange answers the method echo with its parameter v, and time.
type exchange struct {
	fake.WebSocket
	t      *testing.T
	set    *pool.Set
	client *Client

	mu    sync.Mutex
	asked []query
	used  map[int64]int // by minute
	log   bytes.Buffer

	handle func(q query) bool // see on
}

// on sets what answers instead if it returns true. It is called in the order of
// the requests of a connection, and may wait only in a goroutine.
func (x *exchange) on(handle func(q query) bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.handle = handle
}

func (x *exchange) Write(p []byte) (int, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.log.Write(p)
}

func (x *exchange) logged(what string) int {
	x.mu.Lock()
	defer x.mu.Unlock()
	return strings.Count(x.log.String(), what)
}

// run is a test in a bubble with an exchange and a client. The limits are known
// from the start unless cfg.Limits is set.
func run(t *testing.T, change func(x *exchange, cfg *Config), f func(t *testing.T, x *exchange)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		x := &exchange{t: t, used: map[int64]int{}}
		x.Message = func(c *fake.Conn, msg []byte) {
			q := query{conn: c, at: time.Now()}
			if err := json.Unmarshal(msg, &q); err != nil {
				t.Error(err)
			}
			x.mu.Lock()
			x.asked = append(x.asked, q)
			x.used[time.Now().Unix()/60] += map[string]int{"time": 1, "echo": 2}[q.Method]
			handle := x.handle
			x.mu.Unlock()
			if handle == nil || !handle(q) {
				x.reply(q)
			}
		}
		log := slog.New(slog.NewTextHandler(x, &slog.HandlerOptions{Level: slog.LevelDebug}))
		set, err := pool.Open(pool.Config{Weights: []byte(weights), Limits: []byte(limits), Log: log})
		if err != nil {
			t.Fatal(err)
		}
		cfg := Config{Host: "api", URL: "ws://api/ws", Set: set, Log: log, Options: []wscl.Option{wscl.NetDialer(x.Dial)}}
		if change != nil {
			change(x, &cfg)
		}
		if !cfg.Limits {
			if err := set.SetLimits("api", []pool.Window{{Kind: pool.Weight, Every: time.Minute, Limit: 2400}}); err != nil {
				t.Fatal(err)
			}
		}
		x.set, x.client = set, New(cfg)
		defer x.client.Close()
		f(t, x)
	})
}

// reply answers a request, as if it had been read just now.
func (x *exchange) reply(q query) {
	result := fmt.Sprintf(`{"v":%d}`, q.Params["v"])
	if q.Method == "time" {
		result = fmt.Sprintf(`{"serverTime":%d}`, time.Now().UnixMilli())
	}
	x.answer(q, 200, `"result":`+result)
}

func (x *exchange) answer(q query, status int, body string) {
	x.mu.Lock()
	used := x.used[time.Now().Unix()/60]
	x.mu.Unlock()
	q.conn.Send(fmt.Sprintf(`{"id":%d,"status":%d,%s,"rateLimits":[{"rateLimitType":"REQUEST_WEIGHT","interval":"MINUTE","intervalNum":1,"limit":2400,"count":%d}]}`, q.ID, status, body, used))
}

// after answers later.
func (x *exchange) after(d time.Duration, q query) bool {
	time.AfterFunc(d, func() { x.reply(q) })
	return true
}

// echoes returns the requests but those for the time.
func (x *exchange) echoes() (all []query) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, q := range x.asked {
		if q.Method == "echo" {
			all = append(all, q)
		}
	}
	return all
}

func (x *exchange) times() int {
	x.mu.Lock()
	defer x.mu.Unlock()
	return len(slices.DeleteFunc(slices.Clone(x.asked), func(q query) bool { return q.Method != "time" }))
}

var echoFields = wire.Need("v")

func readEcho(r *wire.Reader) (v int) {
	for range r.Object(echoFields) {
		v = int(r.Int())
	}
	return v
}

func (x *exchange) echo(ctx context.Context, v int) (int, error) {
	return x.client.Read(ctx, Request{Name: "echo", Params: map[string]any{"v": v}}, readEcho)
}

// must makes a request that must succeed, and returns how long it took.
func (x *exchange) must(v int) time.Duration {
	x.t.Helper()
	start := time.Now()
	if got, err := x.echo(x.t.Context(), v); err != nil || got != v {
		x.t.Errorf("%d: %d, %v", v, got, err)
	}
	return time.Since(start)
}

// warm connects and lets the pool measure the weight, for which a request goes
// alone.
func (x *exchange) warm() {
	x.t.Helper()
	for range 5 {
		x.must(1)
		time.Sleep(100 * time.Millisecond)
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	x.asked = nil
}

// together makes n requests at once, which all must succeed.
func (x *exchange) together(from, n int) (longest time.Duration) {
	x.t.Helper()
	took := make([]time.Duration, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { took[i] = x.must(from + i) })
	}
	wg.Wait()
	return slices.Max(took)
}

// TestOrder: replies find their requests in whatever order they come.
func TestOrder(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		var mu sync.Mutex
		away, most := 0, 0
		x.on(func(q query) bool {
			if q.Method == "time" {
				return false
			}
			mu.Lock()
			away++
			most = max(most, away)
			mu.Unlock()
			time.AfterFunc(rand.N(time.Second), func() {
				mu.Lock()
				away--
				mu.Unlock()
				x.reply(q)
			})
			return true
		})
		x.together(1, 300)
		if most != 10 {
			t.Errorf("%d requests at a time, want 10", most)
		}
		ids := map[int64]bool{}
		for _, q := range x.echoes() {
			ids[q.ID] = true
		}
		if len(ids) != 300 || len(x.Conns()) != 1 {
			t.Errorf("%d ids, %d connections", len(ids), len(x.Conns()))
		}
	})
}

// TestLate: a reply that comes too late does not go to the next request, though
// that has the same place.
func TestLate(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		x.warm()
		first := true
		x.on(func(q query) bool {
			switch {
			case q.Method == "time":
				return false
			case q.Params["v"] == 2 && first:
				first = false
				return x.after(5500*time.Millisecond, q)
			default:
				return x.after(time.Second, q)
			}
		})
		// Others keep the connection busy, so that it does not count as silent.
		var others sync.WaitGroup
		others.Go(func() {
			for i := range 12 {
				x.must(100 + i)
			}
		})
		if took := x.must(2); took != 6*time.Second {
			t.Errorf("took %v, want 5 s for the first attempt and 1 s for the second", took)
		}
		others.Wait()
		if n := len(x.Conns()); n != 1 {
			t.Errorf("%d connections", n)
		}
		if n := x.logged(`msg="connection lost"`); n != 1 {
			t.Errorf("%d records", n)
		}
	})
}

// TestSilent: a connection over which nothing comes is replaced before the
// second attempt, and once, however many requests there are.
func TestSilent(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		x.warm()
		x.on(func(q query) bool { return q.conn.N == 0 })
		if took := x.together(10, 10); took < 5*time.Second || took > 7*time.Second {
			t.Errorf("took %v", took)
		}
		if n := len(x.Attempts()); n != 2 {
			t.Errorf("%d attempts to connect, want 2", n)
		}
	})
}

// TestBreak: whoever waits for a reply learns at once that the connection has
// broken.
func TestBreak(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		x.warm()
		x.on(func(q query) bool { return q.conn.N == 0 })
		time.AfterFunc(time.Second, func() { x.Conns()[0].Break() })
		if took := x.together(10, 10); took > 2500*time.Millisecond {
			t.Errorf("took %v", took)
		}
		if n := len(x.echoes()); n != 20 {
			t.Errorf("%d requests, want twice 10", n)
		}
	})
}

// TestReplace: while a connection is replaced, no request is lost or sent
// twice, and the old one goes when its last reply has come.
func TestReplace(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		x.warm()
		x.on(func(q query) bool { return q.Method == "echo" && x.after(4*time.Second, q) })
		var wg sync.WaitGroup
		wg.Go(func() { x.together(10, 5) })
		time.Sleep(time.Second)
		x.Last().Send(`{"event":{"e":"serverShutdown","E":1770123456789,"T":1770124000000}}`)
		time.Sleep(time.Second)
		old, next := x.Conns()[0], x.Conns()[1]
		wg.Go(func() { x.together(20, 5) })
		time.Sleep(1500 * time.Millisecond)
		if !old.Alive() {
			t.Error("the old connection is closed, and its replies have not come")
		}
		wg.Wait()
		time.Sleep(2 * time.Second)
		if old.Alive() || !next.Alive() {
			t.Error("the old connection is still there, or the new one is not")
		}
		for _, q := range x.echoes() {
			if want := q.Params["v"] >= 20; (q.conn == next) != want {
				t.Errorf("request %d went over connection %d", q.Params["v"], q.conn.N)
			}
		}
		if n := len(x.echoes()); n != 10 {
			t.Errorf("%d requests, want 10", n)
		}
	})
}

// TestReplaceBreaks: the old connection breaks while its replies are waited for.
// The new one goes on alone.
func TestReplaceBreaks(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		x.warm()
		x.on(func(q query) bool { return q.conn.N == 0 && q.Method == "echo" })
		var wg sync.WaitGroup
		wg.Go(func() { x.must(2) })
		time.Sleep(time.Second)
		x.Last().Send(`{"event":{"e":"serverShutdown"}}`)
		time.Sleep(time.Second)
		x.Conns()[0].Break()
		wg.Wait()
		time.Sleep(time.Minute)
		if n := len(x.Conns()); n != 2 || !x.Last().Alive() {
			t.Errorf("%d connections", n)
		}
	})
}

// TestReplaceTimeout: the last one who waits on the old connection has had
// enough, by the time or by the context, and then it goes as well.
func TestReplaceTimeout(t *testing.T) {
	for _, cancel := range []bool{true, false} {
		run(t, nil, func(t *testing.T, x *exchange) {
			x.warm()
			x.on(func(q query) bool { return q.conn.N == 0 && q.Method == "echo" })
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			var wg sync.WaitGroup
			wg.Go(func() {
				if _, err := x.echo(ctx, 2); (err == context.Canceled) != cancel {
					t.Error(err)
				}
			})
			time.Sleep(time.Second)
			x.Last().Send(`{"event":{"e":"serverShutdown"}}`)
			time.Sleep(time.Second)
			if cancel {
				stop()
			}
			wg.Wait()
			time.Sleep(2 * time.Second)
			if c := x.Conns(); len(c) != 2 || c[0].Alive() || !c[1].Alive() {
				t.Errorf("cancel %v: %d connections", cancel, len(c))
			}
		})
	}
}

// TestReplaceFails: the connection that is to take over breaks. The old one goes
// on until another one works.
func TestReplaceFails(t *testing.T) {
	for _, busy := range []bool{true, false} {
		run(t, nil, func(t *testing.T, x *exchange) {
			x.warm()
			x.on(func(q query) bool { return q.Method == "echo" && q.Params["v"] == 2 && x.after(4*time.Second, q) })
			x.Accept = func(n int) (int, http.Header, string) {
				if n >= 2 && n <= 4 {
					return 0, nil, ""
				}
				return 101, nil, ""
			}
			x.WebSocket.Opened = func(c *fake.Conn) {
				if c.N == 1 {
					time.AfterFunc(50*time.Millisecond, c.Break)
				}
			}
			var wg sync.WaitGroup
			if busy {
				wg.Go(func() { x.must(2) })
				time.Sleep(time.Second)
			}
			x.Last().Send(`{"event":{"e":"serverShutdown"}}`)
			time.Sleep(time.Second)
			for i := range 10 {
				if took := x.must(10 + i); took > 0 {
					t.Errorf("busy %v: took %v", busy, took)
				}
				time.Sleep(300 * time.Millisecond)
			}
			wg.Wait()
			time.Sleep(20 * time.Second)
			if x.Conns()[0].Alive() || !x.Last().Alive() {
				t.Errorf("busy %v: the connection has not been replaced", busy)
			}
			x.must(3)
		})
	}
}

// TestLimits: where only the replies tell the limits, the first connection asks
// for the time, and nobody has to wait for more than that.
func TestLimits(t *testing.T) {
	run(t, func(_ *exchange, cfg *Config) { cfg.Limits = true }, func(t *testing.T, x *exchange) {
		x.on(func(q query) bool { return x.after(100*time.Millisecond, q) })
		if took := x.must(1); took != 200*time.Millisecond {
			t.Errorf("took %v", took)
		}
		if x.asked[0].Method != "time" || x.times() != 1 {
			t.Errorf("asked first for %s, for the time %d times", x.asked[0].Method, x.times())
		}
		x.Last().Break()
		time.Sleep(3 * time.Second)
		x.together(1, 10)
		if x.times() != 1 || len(x.Conns()) != 2 {
			t.Errorf("%d times for the time, %d connections", x.times(), len(x.Conns()))
		}
	})
}

// TestNoLimits: the first request for the time fails, so the connection is of no
// use, and the next one asks again.
func TestNoLimits(t *testing.T) {
	run(t, func(_ *exchange, cfg *Config) { cfg.Limits = true }, func(t *testing.T, x *exchange) {
		x.on(func(q query) bool {
			if q.conn.N == 0 {
				x.answer(q, 500, `"error":{"code":-1000,"msg":"out of order"}`)
				return true
			}
			return false
		})
		x.must(1)
		if len(x.Conns()) != 2 || x.times() != 2 {
			t.Errorf("%d connections, %d times", len(x.Conns()), x.times())
		}
	})
}

// TestOtherLimits: the replies do not tell the limit that we need. Without it
// nothing can be asked for.
func TestOtherLimits(t *testing.T) {
	run(t, func(_ *exchange, cfg *Config) { cfg.Limits = true }, func(t *testing.T, x *exchange) {
		x.on(func(q query) bool {
			q.conn.Send(fmt.Sprintf(`{"id":%d,"status":200,"result":{"serverTime":%d}}`, q.ID, time.Now().UnixMilli()))
			return true
		})
		if _, err := x.echo(t.Context(), 1); err == nil || !strings.Contains(err.Error(), "does not tell the limit") || len(x.echoes()) != 0 || len(x.Conns()) != 2 {
			t.Errorf("%v, %d requests, %d connections", err, len(x.echoes()), len(x.Conns()))
		}
	})
}

// TestLaterLimits: once the limits are known, a reply is good without them, or
// if it tells others.
func TestLaterLimits(t *testing.T) {
	run(t, func(_ *exchange, cfg *Config) { cfg.Limits = true }, func(t *testing.T, x *exchange) {
		x.warm()
		for i, more := range []string{``, `,"rateLimits":[]`, `,"rateLimits":[{"rateLimitType":"NEW","interval":"MINUTE","intervalNum":1,"limit":5}]`} {
			x.on(func(q query) bool {
				q.conn.Send(fmt.Sprintf(`{"id":%d,"status":200,"result":{"v":%d}%s}`, q.ID, q.Params["v"], more))
				return true
			})
			x.must(i)
		}
		if n := x.logged("does not tell the limit"); n != 1 {
			t.Errorf("%d records", n)
		}
		// A lower limit holds at once.
		x.on(func(q query) bool {
			q.conn.Send(fmt.Sprintf(`{"id":%d,"status":200,"result":{"v":%d},"rateLimits":[{"rateLimitType":"REQUEST_WEIGHT","interval":"MINUTE","intervalNum":1,"limit":30,"count":29}]}`, q.ID, q.Params["v"]))
			return true
		})
		x.must(5)
		if took := x.must(6); took < 20*time.Second {
			t.Errorf("took %v, though the limit is used up", took)
		}
	})
}

// TestTie: the reply comes at the very moment when the time is up. Then it
// counts, and its signal does not stay for the next request.
func TestTie(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		p := <-x.client.free
		p.done <- struct{}{}
		if x.client.forget(p, time.Now(), true) || len(p.done) != 0 {
			t.Error("the reply is not taken")
		}
		x.client.put(p)
	})
}

// TestList reads a result that is an array.
func TestList(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		x.on(func(q query) bool {
			x.answer(q, 200, `"result":[{"v":3},{"v":4}]`)
			return true
		})
		if got, err := x.client.List(t.Context(), Request{Name: "echo"}, readEcho); err != nil || !slices.Equal(got, []int{3, 4}) {
			t.Errorf("%v, %v", got, err)
		}
	})
}

// TestClock: the exchange is asked for the time once a minute while there are
// requests, and that does not keep the connection.
func TestClock(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		for range 600 {
			x.must(1)
			time.Sleep(time.Second)
		}
		if n := x.times(); n != 10 {
			t.Errorf("asked for the time %d times in 10 minutes", n)
		}
		if earliest, ok := x.set.Now(pool.Call{Host: "api", Name: "time"}); !ok || time.Since(earliest.Time()) > 100*time.Millisecond {
			t.Errorf("the clock is %v behind", time.Since(earliest.Time()))
		}
		time.Sleep(idle - 2*time.Second)
		if !x.Last().Alive() {
			t.Error("closed too early")
		}
		time.Sleep(3 * time.Second)
		if x.Last().Alive() || len(x.Conns()) != 1 {
			t.Error("the connection is kept, though nobody needs it")
		}
		time.Sleep(time.Hour)
		if len(x.Conns()) != 1 {
			t.Error("it connects, though nobody has asked")
		}
		x.must(2)
		if len(x.Conns()) != 2 {
			t.Error("no new connection")
		}
	})
}

// TestIdle: a request that has begun before the time is up keeps the connection.
func TestIdle(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		x.must(1)
		x.on(func(q query) bool { return q.Method == "echo" && x.after(4*time.Second, q) })
		time.Sleep(idle - 2*time.Second)
		x.must(2)
		time.Sleep(idle - time.Second)
		x.must(3)
		if n := len(x.Conns()); n != 1 {
			t.Errorf("%d connections", n)
		}
	})
}

// TestBan: a ban is told at once, and nothing goes out until it is over.
func TestBan(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		x.warm()
		x.on(func(q query) bool {
			if q.Params["v"] != 2 {
				return false
			}
			x.answer(q, 418, fmt.Sprintf(`"error":{"code":-1003,"msg":"IP banned","data":{"serverTime":%d,"retryAfter":%d}}`, time.Now().UnixMicro(), time.Now().Add(time.Hour).UnixMicro()))
			time.AfterFunc(10*time.Millisecond, q.conn.Break)
			return true
		})
		if _, err := x.echo(t.Context(), 2); err == nil {
			t.Error("no error")
		} else if e, ok := errors.AsType[*wire.Error](err); (!ok || e.Status != 418) && !errors.Is(err, pool.ErrBanned) {
			t.Errorf("the ban: %v", err)
		}
		attempts := len(x.Attempts())
		for range 50 {
			start := time.Now()
			if _, err := x.echo(t.Context(), 3); !errors.Is(err, pool.ErrBanned) || time.Since(start) > 0 {
				t.Errorf("during the ban: %v after %v", err, time.Since(start))
			}
			time.Sleep(time.Minute)
		}
		if n := len(x.Attempts()); n != attempts || len(x.echoes()) != 1 {
			t.Errorf("%d attempts to connect during the ban, %d requests", n-attempts, len(x.echoes()))
		}
		time.Sleep(11 * time.Minute)
		x.must(4)
	})
}

// TestTooMany: after 429 the next request waits.
func TestTooMany(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		x.warm()
		x.on(func(q query) bool {
			if q.Params["v"] != 2 {
				return false
			}
			x.answer(q, 429, fmt.Sprintf(`"error":{"code":-1003,"msg":"Too many","data":{"serverTime":%d,"retryAfter":%d}}`, time.Now().UnixMilli(), time.Now().Add(20*time.Second).UnixMilli()))
			return true
		})
		if _, err := x.echo(t.Context(), 2); err == nil {
			t.Error("no error")
		}
		if took := x.must(3); took < 19*time.Second || took > 21*time.Second {
			t.Errorf("waited %v", took)
		}
		if n := x.logged("msg=refused"); n != 0 {
			t.Errorf("429 is in the log twice")
		}
	})
}

// TestUnreachable: if there is no connection, two attempts are waited for, and
// after that nothing, until it works again.
func TestUnreachable(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		var mu sync.Mutex
		down := true
		x.Accept = func(int) (int, http.Header, string) {
			mu.Lock()
			defer mu.Unlock()
			if down {
				return 0, nil, ""
			}
			return 101, nil, ""
		}
		start := time.Now()
		_, err := x.echo(t.Context(), 1)
		if _, ok := errors.AsType[*wire.TransportError](err); !ok || time.Since(start) > time.Second || len(x.Attempts()) != 2 {
			t.Errorf("%v after %v and %d attempts", err, time.Since(start), len(x.Attempts()))
		}
		for range 60 {
			start := time.Now()
			if _, err := x.echo(t.Context(), 1); err == nil || time.Since(start) > 0 {
				t.Errorf("%v after %v", err, time.Since(start))
			}
			time.Sleep(time.Second)
		}
		if n := len(x.Attempts()); n > 8 {
			t.Errorf("%d attempts in a minute", n)
		}
		mu.Lock()
		down = false
		mu.Unlock()
		time.Sleep(31 * time.Second)
		if took := x.must(2); took > 0 {
			t.Errorf("took %v", took)
		}
		// Now it counts anew.
		time.Sleep(2 * time.Minute)
		x.must(3)
		x.Last().Break()
		x.must(4)
	})
}

// TestHangs: the exchange lets us in, but does not say so.
func TestHangs(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		x.Handshake = time.Minute
		start := time.Now()
		_, err := x.echo(t.Context(), 1)
		if _, ok := errors.AsType[*wire.TransportError](err); !ok || time.Since(start) > 3*timeout {
			t.Errorf("%v after %v", err, time.Since(start))
		}
		x.client.Close()
		time.Sleep(time.Minute)
	})
}

// TestBanAtTheDoor: whoever waits for a connection learns at once that there is
// a ban.
func TestBanAtTheDoor(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		x.Handshake = 100 * time.Millisecond
		x.Accept = func(n int) (int, http.Header, string) {
			switch n {
			case 0:
				return 418, http.Header{"Retry-After": {"120"}}, `{"code":-1003,"msg":"IP banned"}`
			case 1:
				return 0, nil, ""
			default:
				return 101, nil, ""
			}
		}
		start := time.Now()
		if _, err := x.echo(t.Context(), 1); !errors.Is(err, pool.ErrBanned) || time.Since(start) != 100*time.Millisecond {
			t.Errorf("%v after %v", err, time.Since(start))
		}
		// The ban does not count as one of the two attempts that may fail.
		for x.set.Banned() != nil {
			time.Sleep(10 * time.Millisecond)
		}
		x.must(2)
		if n := len(x.Attempts()); n != 3 {
			t.Errorf("%d attempts to connect", n)
		}
	})
}

// TestBanInTheQueue: the same if the ban comes while the connection waits for
// its right.
func TestBanInTheQueue(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		x.warm()
		time.Sleep(idle + time.Second) // now there is no connection
		var tickets []*pool.Ticket
		for range 2 {
			ticket, err := x.set.Acquire(t.Context(), pool.Call{Host: "api", Name: "echo"})
			if err != nil {
				t.Fatal(err)
			}
			tickets = append(tickets, ticket)
		}
		tickets[0].Done(pool.Reply{Status: 429, RetryAfter: time.Hour})
		time.AfterFunc(time.Second, func() { tickets[1].Done(pool.Reply{Status: 418, RetryAfter: time.Hour}) })
		start := time.Now()
		if _, err := x.echo(t.Context(), 1); !errors.Is(err, pool.ErrBanned) || time.Since(start) != time.Second {
			t.Errorf("%v after %v", err, time.Since(start))
		}
	})
}

// TestTimeout: a request may have more time than others.
func TestTimeout(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		x.on(func(q query) bool { return x.after(timeout+time.Second, q) })
		if _, err := x.client.Read(t.Context(), Request{Name: "echo", Timeout: 2 * timeout}, readEcho); err != nil {
			t.Error(err)
		}
	})
}

// TestSpent: the weight of a request that has gone out counts, also if there is
// no reply; that of one that has not gone out does not.
func TestSpent(t *testing.T) {
	const record = "msg=request host=api pool=query call=api/echo status=0 "
	run(t, nil, func(t *testing.T, x *exchange) {
		x.warm()
		time.Sleep(idle + time.Second)
		if _, err := x.client.send(t.Context(), Request{Name: "echo"}, nil); err != errNoLine || x.logged(record) != 0 {
			t.Errorf("without a connection: %v, %d records", err, x.logged(record))
		}
		x.on(func(query) bool { return true })
		if _, err := x.echo(t.Context(), 1); err == nil || x.logged(record) != attempts {
			t.Errorf("without a reply: %v, %d records", err, x.logged(record))
		}
	})
}

// TestEnded: no request goes over a line that has ended.
func TestEnded(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		over := &line{reason: errors.New("broken")}
		k := &link{c: x.client, news: make(chan struct{})}
		if k.use(over); k.line != nil {
			t.Error("the line is used")
		}
		p := <-x.client.free
		if x.client.expect(over, p, 1) != nil {
			t.Error("a reply is expected over it")
		}
		x.client.put(p)
	})
}

// TestFarAway: connections that break soon make the pauses of the session
// longer. Nobody waits in a long one.
func TestFarAway(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		x.WebSocket.Opened = func(c *fake.Conn) { time.AfterFunc(2*time.Second, c.Break) }
		told := 0
		for start := time.Now(); time.Since(start) < 5*time.Minute; time.Sleep(time.Second) {
			begun := time.Now()
			_, err := x.echo(t.Context(), 1)
			if _, ok := errors.AsType[*wire.TransportError](err); ok {
				told++
			} else if err != nil {
				t.Error(err)
			}
			if took := time.Since(begun); took > 2*timeout {
				t.Errorf("%v after %v", err, took)
			}
		}
		if told == 0 {
			t.Error("nobody has been told")
		}
	})
}

// TestErrors: what the exchange refuses is asked once, and what fails twice.
func TestErrors(t *testing.T) {
	for _, c := range []struct {
		name, body string
		status     int
		asked      int
		log        string
		right      func(err error) bool
	}{
		{"refused", `"error":{"code":-1121,"msg":"Invalid symbol."}`, 400, 1, "msg=refused", func(err error) bool {
			e, ok := errors.AsType[*wire.Error](err)
			return ok && e.Status == 400 && e.Code == -1121
		}},
		{"out of order", `"error":{"code":-1000,"msg":"?"}`, 503, 2, "msg=refused", func(err error) bool {
			e, ok := errors.AsType[*wire.Error](err)
			return ok && e.Status == 503
		}},
		{"another format", `"result":{"w":1}`, 200, 1, `msg="unexpected format"`, isFormat},
		{"an envelope of another format", `"result":{"v":1},"rateLimits":7`, 200, 1, `msg="unexpected format"`, isFormat},
	} {
		run(t, nil, func(t *testing.T, x *exchange) {
			x.on(func(q query) bool {
				if q.Method == "echo" {
					x.answer(q, c.status, c.body)
				}
				return q.Method == "echo"
			})
			_, err := x.echo(t.Context(), 1)
			if !c.right(err) || len(x.echoes()) != c.asked || x.logged(c.log) != 1 {
				t.Errorf("%s: %v, asked %d times, %d records", c.name, err, len(x.echoes()), x.logged(c.log))
			}
		})
	}
}

func isFormat(err error) bool {
	_, ok := errors.AsType[*wire.FormatError](err)
	return ok
}

// TestNotUnderstood: the exchange cannot read a request and does not know whose
// it is.
func TestNotUnderstood(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		x.on(func(q query) bool {
			if q.Method == "echo" {
				q.conn.Send(`{"id":null,"status":400,"error":{"code":-1135,"msg":"Invalid JSON request."}}`)
				q.conn.Send(`{"id":null}`)
			}
			return q.Method == "echo"
		})
		if _, err := x.echo(t.Context(), 1); !errors.Is(err, wire.ErrNoReply) {
			t.Error(err)
		}
		if x.logged("Invalid JSON") == 0 || x.logged("unexpected format") == 0 {
			t.Error("nothing in the log")
		}
	})
}

// TestCancel: a request that nobody wants any more gives its place back.
func TestCancel(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		x.warm()
		x.on(func(q query) bool { return q.Method == "echo" && x.after(300*time.Millisecond, q) })
		for i := range 50 {
			// Some give up at the very moment when the reply comes.
			ctx, cancel := context.WithTimeout(t.Context(), time.Duration(100+i%3*100)*time.Millisecond)
			if v, err := x.echo(ctx, i); err != context.DeadlineExceeded && (err != nil || v != i || i%3 != 2) {
				t.Errorf("%d: %d, %v", i, v, err)
			}
			cancel()
		}
		x.together(100, 30)
		if n := len(x.client.free); n != 10 {
			t.Errorf("%d places are free", n)
		}
	})
}

// TestClose: Close ends requests on their way and those that wait to connect.
func TestClose(t *testing.T) {
	for _, connected := range []bool{true, false} {
		run(t, nil, func(t *testing.T, x *exchange) {
			if connected {
				x.warm()
			} else {
				x.Handshake = 5 * time.Second
			}
			x.on(func(query) bool { return true })
			var wg sync.WaitGroup
			for i := range 15 {
				wg.Go(func() {
					if _, err := x.echo(t.Context(), i); !errors.Is(err, ErrClosed) {
						t.Errorf("connected %v: %v", connected, err)
					}
				})
			}
			time.Sleep(time.Second)
			start := time.Now()
			x.client.Close()
			if connected && x.Last().Alive() {
				t.Error("the connection is open after Close")
			}
			wg.Wait()
			if time.Since(start) > time.Second {
				t.Errorf("connected %v: closed after %v", connected, time.Since(start))
			}
			if _, err := x.echo(t.Context(), 1); !errors.Is(err, ErrClosed) {
				t.Errorf("after Close: %v", err)
			}
			x.client.Close()
			time.Sleep(5 * time.Second) // the exchange is still at the handshake
		})
	}
}

// TestBuffer: buffers are used again, but not the very large ones.
func TestBuffer(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		for _, c := range []struct {
			size int
			kept bool
		}{{1000, true}, {kept * 2, false}} {
			x.on(func(q query) bool {
				if q.Method == "echo" {
					x.answer(q, 200, `"result":{"v":1,"more":"`+strings.Repeat("x", c.size)+`"}`)
				}
				return q.Method == "echo"
			})
			for range 10 {
				if _, err := x.echo(t.Context(), 1); err != nil {
					t.Fatal(err)
				}
			}
			large := 0
			for range x.client.places { // one after another, they come round
				p := <-x.client.free
				if p.result != nil || p.reply.Limits != nil {
					t.Error("a place keeps a reply")
				}
				if cap(p.buffer) >= c.size {
					large++
				}
				x.client.put(p)
			}
			if (large > 0) != c.kept {
				t.Errorf("%d buffers are kept after replies of %d", large, c.size)
			}
		}
	})
}

// TestMisuse: a value that cannot be sent.
func TestMisuse(t *testing.T) {
	run(t, nil, func(t *testing.T, x *exchange) {
		if _, err := x.client.Read(t.Context(), Request{Name: "echo", Params: map[string]any{"v": func() {}}}, readEcho); err == nil {
			t.Error("no error")
		}
		x.together(1, 20)
	})
}

// TestChaos: connections break, fall silent and are replaced, replies are late
// or do not come. Whoever gets a reply gets the right one, everybody gets an
// end, and all places come back.
func TestChaos(t *testing.T) {
	for seed := *firstSeed; seed < *firstSeed+*seeds; seed++ {
		run(t, func(_ *exchange, cfg *Config) { cfg.Limits = seed%2 == 0 }, func(t *testing.T, x *exchange) {
			var mu sync.Mutex
			var calm atomic.Bool
			r := rand.New(rand.NewPCG(seed, 1))
			n := func(k int) int {
				mu.Lock()
				defer mu.Unlock()
				return r.IntN(k)
			}
			x.Accept = func(int) (int, http.Header, string) {
				if n(6) == 0 && !calm.Load() {
					return 0, nil, ""
				}
				return 101, nil, ""
			}
			x.on(func(q query) bool {
				switch k := n(600); {
				case k < 2:
					q.conn.Break()
				case k < 3:
					q.conn.Mute()
				case k < 6:
					q.conn.Send(`{"event":{"e":"serverShutdown"}}`)
					return false
				case k < 10: // no reply
				case k < 20:
					return x.after(time.Duration(4000+n(2000))*time.Millisecond, q)
				default:
					return x.after(time.Duration(n(400))*time.Millisecond, q)
				}
				return true
			})
			good, bad := 0, 0
			var wg sync.WaitGroup
			for i := range 20 {
				wg.Go(func() {
					for j := range 60 {
						ctx, cancel := context.WithTimeout(t.Context(), time.Duration(500+n(60000))*time.Millisecond)
						v, err := x.echo(ctx, i*1000+j)
						cancel()
						mu.Lock()
						if err != nil {
							bad++
						} else if good++; v != i*1000+j {
							t.Errorf("seed %d: %d got %d", seed, i*1000+j, v)
						}
						mu.Unlock()
						time.Sleep(time.Duration(n(1000)) * time.Millisecond)
						if err != nil { // as a caller would who is told that there is no connection
							time.Sleep(5 * time.Second)
						}
					}
				})
			}
			wg.Wait()
			if good < 200 {
				t.Errorf("seed %d: only %d of 1200 went well", seed, good)
			}
			x.on(nil)
			calm.Store(true)
			time.Sleep(time.Minute)
			x.client.mu.Lock()
			for _, l := range x.client.link.lines {
				if l.waiting != 0 {
					t.Errorf("seed %d: a line with %d who wait", seed, l.waiting)
				}
			}
			x.client.mu.Unlock()
			if len(x.client.free) != 10 || x.together(1, 10) > time.Second {
				t.Errorf("seed %d: %d places are free", seed, len(x.client.free))
			}
			if t.Failed() {
				t.Logf("seed %d: %d good, %d bad", seed, good, bad)
			}
		})
	}
}
