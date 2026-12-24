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
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"runtime"
	"runtime/debug"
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
	"github.com/pequin/exmd/internal/binance/internal/session"
	"github.com/pequin/exmd/internal/conductor"
	"github.com/pequin/exmd/internal/market"
)

const (
	weights = `{"stream": {"dial": {"charges": [{"pool": "handshake", "connections": 1}]}}, "other": {"dial": {"charges": [{"pool": "handshake", "connections": 1}]}}}`
	limits  = `{"pools": {"handshake": {"usage": "none", "fixed": true, "parallel": 8, "windows": [{"kind": "connections", "every": "5m", "limit": 300, "sliding": true}]}},
		"hosts": {"stream": {"socket": {"messages": 5, "every": "1s", "streams": 1024, "request": 200, "load": 10000, "lifetime": "4h"}},
			"other": {"socket": {"messages": 5, "every": "1s", "streams": 1000, "request": 200, "load": 10000, "lifetime": "4h"}}}}`
)

// exchange is a server with streams of numbers.
type exchange struct {
	fake.WebSocket
	t *testing.T

	mu     sync.Mutex
	subs   map[*fake.Conn]map[string]bool
	number map[string]int64                     // of the last event
	size   map[string]int                       // bytes of an event
	every  map[string]int                       // in how many steps there is one; 0 is 1
	most   int                                  // streams of a connection
	bad    map[string]bool                      // streams that are refused
	shut   func(c *fake.Conn) bool              // breaks the connection at a SUBSCRIBE
	deaf   func(c *fake.Conn) bool              // does not answer
	mute   func(c *fake.Conn, name string) bool // does not send a stream
	down   sync.Map                             // addresses that let nobody in
	asked  map[string]int                       // requests by method
	long   int                                  // the longest request
}

func newExchange(t *testing.T) *exchange {
	x := &exchange{t: t, subs: map[*fake.Conn]map[string]bool{}, number: map[string]int64{}, size: map[string]int{}, every: map[string]int{},
		most: 1024, bad: map[string]bool{}, asked: map[string]int{}}
	x.Handshake = 200 * time.Millisecond
	x.Message = x.request
	return x
}

func (x *exchange) request(c *fake.Conn, msg []byte) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.long = max(x.long, len(msg))
	var q struct {
		ID     int64    `json:"id"`
		Method string   `json:"method"`
		Params []string `json:"params"`
	}
	if err := json.Unmarshal(msg, &q); err != nil {
		x.t.Error(err)
	}
	x.asked[q.Method]++
	if x.shut != nil && q.Method == subscribe && x.shut(c) {
		c.Shut(1008)
		return
	}
	if x.deaf != nil && x.deaf(c) {
		return
	}
	refuse := func(text string) {
		c.Send(fmt.Sprintf(`{"error":{"code":2,"msg":%q},"id":%d}`, text, q.ID))
	}
	have := x.subs[c]
	if have == nil {
		have = map[string]bool{}
		x.subs[c] = have
	}
	switch q.Method {
	case subscribe:
		if slices.ContainsFunc(q.Params, func(name string) bool { return x.bad[name] }) {
			refuse("Invalid request: request ID must be good")
			return
		}
		if len(have)+len(q.Params) > x.most {
			refuse("Too many subscriptions")
			return
		}
		for _, name := range q.Params {
			have[name] = true
			if _, ok := x.number[name]; !ok {
				x.number[name] = 0
			}
		}
		c.Send(fmt.Sprintf(`{"result":null,"id":%d}`, q.ID))
	case unsubscribe:
		for _, name := range q.Params {
			delete(have, name)
		}
		c.Send(fmt.Sprintf(`{"result":null,"id":%d}`, q.ID))
	case list:
		names, _ := json.Marshal(slices.Collect(maps.Keys(have)))
		c.Send(fmt.Sprintf(`{"result":%s,"id":%d}`, names, q.ID))
	}
}

// send sends the next event of every stream to all who have it.
func (x *exchange) send(step int) {
	x.mu.Lock()
	defer x.mu.Unlock()
	msgs := map[string]string{}
	for name := range x.number {
		if step%max(1, x.every[name]) == 0 {
			x.number[name]++
			n := x.number[name]
			msgs[name] = fmt.Sprintf(`{"stream":%q,"data":{"U":%d,"u":%d,"p":0,"x":"%s"}}`, name, n, n, strings.Repeat("x", x.size[name]))
		}
	}
	for c, have := range x.subs {
		if !c.Alive() {
			delete(x.subs, c)
			continue
		}
		for name := range have {
			if msgs[name] != "" && (x.mute == nil || !x.mute(c, name)) {
				c.Send(msgs[name])
			}
		}
	}
}

// trade sends events every step until stop.
func (x *exchange) trade(step time.Duration) (stop func()) {
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := 0; ; i++ {
			select {
			case <-time.After(step):
				x.send(i)
			case <-done:
				return
			}
		}
	})
	return func() { close(done); wg.Wait() }
}

func (x *exchange) see(look func()) {
	x.mu.Lock()
	defer x.mu.Unlock()
	look()
}

// alive returns the connections that are open, the oldest first.
func (x *exchange) alive() (open []*fake.Conn) {
	for _, c := range x.Conns() {
		if c.Alive() {
			open = append(open, c)
		}
	}
	return open
}

// with returns the open connections that have a stream.
func (x *exchange) with(name string) (open []*fake.Conn) {
	for _, c := range x.alive() {
		x.see(func() {
			if x.subs[c][name] {
				open = append(open, c)
			}
		})
	}
	return open
}

// user is who gets the events.
type user struct {
	t      *testing.T
	inside sync.Map // the symbols whose callbacks run

	mu    sync.Mutex
	last  map[string]int64
	got   map[string]int
	lost  map[string]int64 // events that are missing
	gaps  int
	open  map[string]int64 // gaps that have been told, until the next event
	shut  atomic.Bool
	chaos bool // a hole may be there without a gap
}

func (u *user) enter(symbol string) func() {
	if u.shut.Load() {
		u.t.Errorf("%s: an event after Close", symbol)
	}
	if _, twice := u.inside.LoadOrStore(symbol, true); twice {
		u.t.Errorf("%s: two at a time", symbol)
	}
	u.mu.Lock()
	return func() { u.mu.Unlock(); u.inside.Delete(symbol) }
}

func (u *user) emit(e *event) {
	defer u.enter(e.symbol)()
	n := e.order.Last
	last, ok := u.last[e.symbol]
	next, told := u.open[e.symbol]
	switch {
	case !ok:
	case n <= last:
		u.t.Errorf("%s: %d after %d", e.symbol, n, last)
	case n > last+1 && u.chaos && !told: // it has been away
	case n > last+1:
		u.lost[e.symbol] += n - last - 1
		if !told || next != n {
			u.t.Errorf("%s: %d after %d, and no word of it", e.symbol, n, last)
		}
	case told:
		u.t.Errorf("%s: a gap before %d, but nothing is missing", e.symbol, n)
	}
	delete(u.open, e.symbol)
	u.last[e.symbol] = n
	u.got[e.symbol]++
}

func (u *user) gap(g market.Gap) {
	defer u.enter(g.Symbol)()
	u.gaps++
	if g.Next != 0 {
		u.open[g.Symbol] = g.Next
	}
}

func (u *user) see(look func()) {
	u.mu.Lock()
	defer u.mu.Unlock()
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

// count counts the records that have all these parts.
func (l *logs) count(parts ...string) (n int) {
	l.mu.Lock()
	defer l.mu.Unlock()
next:
	for line := range strings.Lines(l.b.String()) {
		for _, part := range parts {
			if !strings.Contains(line, part) {
				continue next
			}
		}
		n++
	}
	return n
}

// rig is a feed of an exchange with a user.
type rig struct {
	*Feed[event]
	t    *testing.T
	x    *exchange
	u    *user
	l    *logs
	c    *conductor.Conductor
	stop func()
}

// numbered is the kind of the streams of the exchange.
func numbered() Kind[event] {
	k := testKind
	k.Key, k.Apart = Number("u", 1), 0
	k.PerSocket = 10
	return k
}

func newRig(t *testing.T, x *exchange, kind Kind[event], step time.Duration) *rig {
	t.Helper()
	return newRigAt(t, x, kind, step, session.Address{})
}

// second is another address of the exchange.
var second = session.Address{Host: "other", URL: "ws://second/second"}

func (x *exchange) dial(ctx context.Context, network, address string) (net.Conn, error) {
	host, _, _ := strings.Cut(address, ":")
	if _, down := x.down.Load(host); down {
		return nil, errors.New("no route")
	}
	return x.Dial(ctx, network, address)
}

func newRigAt(t *testing.T, x *exchange, kind Kind[event], step time.Duration, second session.Address) *rig {
	t.Helper()
	r := &rig{t: t, x: x, l: &logs{}, u: &user{t: t, last: map[string]int64{}, got: map[string]int{}, lost: map[string]int64{}, open: map[string]int64{}}}
	log := slog.New(slog.NewTextHandler(r.l, nil))
	set, err := pool.Open(pool.Config{Weights: []byte(weights), Limits: []byte(limits), Log: log})
	if err != nil {
		t.Fatal(err)
	}
	r.c = conductor.New(log)
	r.stop = x.trade(step)
	r.Feed = Open(Config{Host: "stream", URL: "ws://first/first", Second: second, Set: set, Member: r.c.Join("test"), Log: log, Options: []wscl.Option{wscl.NetDialer(x.dial)}}, kind, r.u.emit, r.u.gap)
	return r
}

// close closes all and checks that it ends soon.
func (r *rig) close() {
	r.t.Helper()
	begin := time.Now()
	r.Feed.Close()
	r.u.shut.Store(true)
	if took := time.Since(begin); took > 2*time.Second {
		r.t.Errorf("Close takes %v", took)
	}
	time.Sleep(2 * lease)
	if n := r.l.count(`msg="action overdue"`); n > 0 {
		r.t.Errorf("the conductor has waited in vain %d times", n)
	}
	for _, s := range r.sockets { // the dispatcher has gone
		if s.granted.Load() && (r.move == nil || r.move.to.socket != s) {
			r.t.Errorf("socket %d still has the permit of a move", s.number)
		}
	}
	r.stop()
	r.c.Close()
}

const lease = 45 * time.Second // of the conductor

// inside runs a function on the dispatcher.
func (r *rig) inside(look func()) {
	done := make(chan struct{})
	if r.post(func() { look(); close(done) }) {
		<-done
	}
}

// layout tells which symbols are on which sockets: "0:A+B 1:C", in order.
func (r *rig) layout() string {
	var all []string
	r.inside(func() {
		for _, s := range r.sockets {
			var names []string
			for _, p := range s.places {
				names = append(names, p.stream.symbol)
			}
			slices.Sort(names)
			all = append(all, fmt.Sprintf("%d:%s", s.side, strings.Join(names, "+")))
		}
	})
	slices.Sort(all)
	return strings.Join(all, " ")
}

func (r *rig) want(when, layout string) {
	r.t.Helper()
	if got := r.layout(); got != layout {
		r.t.Errorf("%s: %s, want %s", when, got, layout)
	}
}

// whole checks that nothing has been lost, and that there is data now.
func (r *rig) whole(when string) {
	r.t.Helper()
	r.lost(when, 0)
}

// lost checks how many gaps there have been.
func (r *rig) lost(when string, gaps int) {
	r.t.Helper()
	r.u.see(func() {
		if r.u.gaps != gaps {
			r.t.Errorf("%s: %d gaps, want %d; lost %v", when, r.u.gaps, gaps, r.u.lost)
		}
	})
	r.x.see(func() {
		r.u.see(func() {
			for name, n := range r.x.number {
				symbol := strings.ToUpper(strings.TrimSuffix(name, "@test"))
				if last, ok := r.u.last[symbol]; ok && n-last > 200 {
					r.t.Errorf("%s: %s is at %d, the exchange at %d", when, symbol, last, n)
				}
			}
		})
	})
}

func test(t *testing.T, f func(t *testing.T)) {
	t.Parallel()
	synctest.Test(t, f)
}

func streams(loads map[string]float64) (list []Stream) {
	for symbol, load := range loads {
		list = append(list, Stream{symbol, load})
	}
	return list
}

// TestTwoCopies: the first copies come at once, the second ones after three
// minutes; a break of either loses nothing, a break of both is told, and then
// there is no waiting.
func TestTwoCopies(t *testing.T) {
	test(t, func(t *testing.T) {
		r := newRig(t, newExchange(t), numbered(), 100*time.Millisecond)
		defer r.close()
		r.Add(Stream{"A", 0}, Stream{"B", 0}, Stream{"C", 0})
		time.Sleep(time.Second)
		r.u.see(func() {
			if r.u.got["A"] < 5 || r.u.got["C"] < 5 {
				t.Errorf("%v after a second", r.u.got)
			}
		})
		time.Sleep(secondAfter - 2*time.Second)
		r.want("before", "0:A+B+C")
		time.Sleep(10 * time.Second)
		r.want("after", "0:A+B+C 1:A+B+C")
		if n := len(r.x.with("a@test")); n != 2 {
			t.Errorf("%d copies", n)
		}
		for i := range 6 {
			r.x.with("a@test")[i%2].Break()
			time.Sleep(time.Minute + 5*time.Second)
			r.whole("one copy breaks")
		}
		for _, c := range r.x.alive() {
			c.Break()
		}
		time.Sleep(2 * time.Second)
		r.lost("both break", 3)
		r.u.see(func() {
			if n := r.u.lost["A"]; n < 1 || n > 10 {
				t.Errorf("%d events lost, 10 come in a second", n)
			}
		})
		time.Sleep(10 * time.Second)
		if n := len(r.x.with("b@test")); n != 2 {
			t.Errorf("%d copies in the end", n)
		}
		if n := r.repeats.Load(); n == 0 {
			t.Error("no repeats")
		}
	})
}

// TestAddRemove: streams come and go while others go on.
func TestAddRemove(t *testing.T) {
	test(t, func(t *testing.T) {
		r := newRig(t, newExchange(t), numbered(), 100*time.Millisecond)
		defer r.close()
		r.Add(Stream{"A", 0}, Stream{"B", 0})
		time.Sleep(4 * time.Minute)
		r.Add(Stream{"C", 0}, Stream{"A", 0})
		time.Sleep(4 * time.Minute)
		r.want("added", "0:A+B+C 1:A+B+C")
		if n := len(r.x.Attempts()); n != 2 {
			t.Errorf("%d connections", n)
		}
		r.Remove("B", "nope")
		time.Sleep(5 * time.Second)
		r.want("removed", "0:A+C 1:A+C")
		if n := len(r.x.with("b@test")); n != 0 {
			t.Errorf("the exchange sends B %d times", n)
		}
		var before int
		r.u.see(func() { before = r.u.got["B"]; delete(r.u.last, "B") })
		time.Sleep(time.Minute)
		r.u.see(func() {
			if r.u.got["B"] != before {
				t.Error("B still comes")
			}
		})
		r.Add(Stream{"B", 0})
		time.Sleep(time.Second)
		r.u.see(func() {
			if r.u.got["B"] == before {
				t.Error("B does not come")
			}
		})
		r.whole("all the time")
		r.Remove("A", "B", "C")
		time.Sleep(5 * time.Second)
		r.want("nothing", "")
		if n := len(r.x.alive()); n != 0 {
			t.Errorf("%d connections for nothing", n)
		}
	})
}

// TestLayout: busy streams get a socket of their own, others share within the
// limits, and requests are not too long.
func TestLayout(t *testing.T) {
	test(t, func(t *testing.T) {
		r := newRig(t, newExchange(t), numbered(), time.Second)
		defer r.close()
		r.Add(streams(map[string]float64{"BUSY": 9000, "HALF": 5100, "X": 4900, "Y": 4000, "Z": 1200})...)
		var many []Stream
		for i := range 25 {
			many = append(many, Stream{fmt.Sprintf("LONGNAMEOFSYMBOL%02d", i), 0})
		}
		r.Add(many...)
		time.Sleep(10 * time.Second)
		var counts []int
		r.inside(func() {
			for _, s := range r.sockets {
				counts = append(counts, len(s.places))
			}
		})
		// BUSY; HALF; X, Y and 8 of the rest; Z and 9; the last 8
		if !slices.Equal(counts, []int{1, 1, 10, 10, 8}) {
			t.Errorf("%v", counts)
		}
		r.x.see(func() {
			if r.x.long > 200 || r.x.long < 150 {
				t.Errorf("the longest request has %d bytes", r.x.long)
			}
			for c, have := range r.x.subs {
				if len(have) > 10 {
					t.Errorf("connection %d has %d", c.N, len(have))
				}
			}
		})
		r.whole("layout")
	})
}

// TestBusy: a stream that becomes busy gets a socket of its own, first one copy
// and then the other, and goes back when it is quiet. Nothing is lost.
func TestBusy(t *testing.T) {
	test(t, func(t *testing.T) {
		r := newRig(t, newExchange(t), numbered(), 100*time.Millisecond)
		defer r.close()
		r.Add(Stream{"A", 0}, Stream{"B", 0}, Stream{"C", 0}, Stream{"D", 0})
		time.Sleep(5 * time.Minute)
		r.want("quiet", "0:A+B+C+D 1:A+B+C+D")
		r.x.see(func() { r.x.size["b@test"] = 700 }) // 7 KB/s of 10
		time.Sleep(45 * time.Second)
		if n := r.l.count("msg=moved", "stream=b@test", "why=busy"); n != 1 {
			t.Errorf("%d moves at first", n)
		}
		time.Sleep(2 * time.Minute)
		r.want("busy", "0:A+C+D 0:B 1:A+C+D 1:B")
		if n := len(r.x.with("b@test")); n != 2 {
			t.Errorf("%d copies of B", n)
		}
		time.Sleep(20 * time.Minute)
		r.want("stays", "0:A+C+D 0:B 1:A+C+D 1:B")
		r.x.see(func() { r.x.size["b@test"] = 0 })
		time.Sleep(50 * time.Minute)
		if n := r.l.count("msg=moved", "stream=b@test", "why=quiet"); n != 1 {
			t.Errorf("%d moves back at first", n)
		}
		for range 130 {
			if time.Sleep(30 * time.Second); r.l.count("msg=moved", "why=quiet") == 2 {
				break
			}
		}
		r.want("quiet again", "0:A+B+C+D 1:A+B+C+D")
		if n := len(r.x.alive()); n != 2 {
			t.Errorf("%d connections", n)
		}
		r.whole("busy")
		// It is busy once more, but one copy has just moved.
		r.x.see(func() { r.x.size["b@test"] = 700 })
		time.Sleep(4 * time.Minute)
		if n := r.l.count("msg=moved"); n != 5 {
			t.Errorf("%d moves in a hurry", n)
		}
		time.Sleep(15 * time.Minute)
		r.want("busy again", "0:A+C+D 0:B 1:A+C+D 1:B")
		if n := r.l.count("msg=moved"); n != 6 || r.l.count(`msg="move failed"`) != 0 {
			t.Errorf("%d moves: %s", n, r.l.b.String())
		}
	})
}

// TestFull: streams that are fine alone are too much together.
func TestFull(t *testing.T) {
	test(t, func(t *testing.T) {
		x := newExchange(t)
		for _, s := range []string{"a", "b", "c", "d"} {
			x.size[s+"@test"] = 350 // about 4 KB/s, 16 together
		}
		r := newRig(t, x, numbered(), 100*time.Millisecond)
		defer r.close()
		r.Add(Stream{"A", 0}, Stream{"B", 0}, Stream{"C", 0}, Stream{"D", 0})
		time.Sleep(30 * time.Minute)
		r.inside(func() {
			for _, s := range r.sockets {
				if s.load > r.budget || s.full > 0 {
					t.Errorf("socket %d carries %.0f", s.number, s.load)
				}
			}
			if len(r.sockets) > 6 {
				t.Errorf("%d sockets", len(r.sockets))
			}
		})
		r.whole("full")
	})
}

// TestBehind: a socket falls behind. The busiest stream leaves it, and what is
// still on its way there is waited for.
func TestBehind(t *testing.T) {
	test(t, func(t *testing.T) {
		x := newExchange(t)
		x.size["b@test"] = 300
		r := newRig(t, x, numbered(), 100*time.Millisecond)
		defer r.close()
		r.Add(Stream{"A", 0}, Stream{"B", 0}, Stream{"C", 0})
		time.Sleep(time.Minute)
		first := x.with("b@test")[0]
		first.Lag(1500 * time.Millisecond)
		time.Sleep(20 * time.Second)
		if n := r.l.count("msg=moved", "stream=b@test", "why=behind"); n != 1 {
			t.Errorf("%d moves: %s", n, r.l.b.String())
		}
		r.whole("behind")
		if r.waited.Load() == 0 {
			t.Error("the new copy has not run ahead")
		}
		first.Lag(0)
		time.Sleep(5 * time.Minute)
		r.whole("behind, later")
	})
}

// TestAllBehind: if all sockets are behind, it is the network, and more
// sockets make it worse.
func TestAllBehind(t *testing.T) {
	test(t, func(t *testing.T) {
		r := newRig(t, newExchange(t), numbered(), 100*time.Millisecond)
		defer r.close()
		r.Add(Stream{"A", 0}, Stream{"B", 0}, Stream{"C", 0})
		time.Sleep(4 * time.Minute)
		for _, c := range r.x.alive() {
			c.Lag(time.Second)
		}
		time.Sleep(time.Minute)
		if n := len(r.x.Attempts()); n != 2 {
			t.Errorf("%d connections", n)
		}
		r.whole("all behind")
	})
}

// TestMoveFails: there is no way to a new socket. The stream stays where it
// is, the log tells why, and it is tried until it works or is not needed.
func TestMoveFails(t *testing.T) {
	for _, c := range []struct {
		name   string
		reason string
		break_ func(x *exchange, on bool)
	}{
		{"no connection", "no connection", func(x *exchange, on bool) {
			if on {
				x.Accept = func(int) (int, http.Header, string) { return 503, nil, "" }
			} else {
				x.Accept = nil
			}
		}},
		{"no answer", "no subscription", func(x *exchange, on bool) {
			if on {
				x.deaf = func(c *fake.Conn) bool { return c.N >= 2 }
			} else {
				x.deaf = nil
			}
		}},
		{"refused", "refused", func(x *exchange, on bool) { x.bad["b@test"] = on }},
	} {
		for _, needed := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, needed %v", c.name, needed), func(t *testing.T) {
				test(t, func(t *testing.T) {
					r := newRig(t, newExchange(t), numbered(), 100*time.Millisecond)
					defer r.close()
					r.Add(Stream{"A", 0}, Stream{"B", 0})
					time.Sleep(4 * time.Minute)
					synctest.Wait()
					r.x.see(func() { c.break_(r.x, true); r.x.size["b@test"] = 700 })
					time.Sleep(3 * time.Minute)
					if n := len(r.x.Attempts()); n > 60 {
						t.Errorf("%d attempts", n)
					}
					if n := r.l.count(`msg="move failed"`, "stream=b@test", c.reason, "attempt=1 "); n < 1 || n > 2 { // of one copy, and of the other
						t.Errorf("%d failures: %s", n, r.l.b.String())
					}
					if l := r.layout(); !strings.Contains(l, "0:A+B") || !strings.Contains(l, "1:A+B") {
						t.Errorf("during: %s", l)
					}
					r.whole("during")
					if !needed {
						r.x.see(func() { r.x.size["b@test"] = 0 })
						time.Sleep(time.Minute)
					}
					synctest.Wait()
					r.x.see(func() { c.break_(r.x, false) })
					time.Sleep(4 * time.Minute)
					if needed {
						r.want("after", "0:A 0:B 1:A 1:B")
					} else {
						r.want("after", "0:A+B 1:A+B")
						if n := r.l.count(`msg="move dropped"`, "stream=b@test"); n < 1 || n > 2 {
							t.Errorf("%d dropped: %s", n, r.l.b.String())
						}
					}
					r.whole("after")
					time.Sleep(time.Second)
					if n := len(r.x.alive()); n != map[bool]int{true: 4, false: 2}[needed] {
						t.Errorf("%d connections in the end", n)
					}
				})
			})
		}
	}
}

// TestRefusedStream: the exchange does not want one stream. The others come,
// and it is tried again now and then.
func TestRefusedStream(t *testing.T) {
	test(t, func(t *testing.T) {
		x := newExchange(t)
		x.bad["bad@test"] = true
		r := newRig(t, x, numbered(), 100*time.Millisecond)
		defer r.close()
		r.Add(Stream{"A", 0}, Stream{"BAD", 0}, Stream{"C", 0}, Stream{"D", 0}, Stream{"E", 0})
		time.Sleep(2 * time.Minute)
		r.want("without it", "0:A+C+D+E")
		time.Sleep(43 * time.Minute)
		r.want("without it", "0:A+C+D+E 1:A+C+D+E")
		if n := len(x.Attempts()); n < 6 || n > 14 {
			t.Errorf("%d connections", n)
		}
		x.see(func() { clear(x.bad) })
		time.Sleep(11 * time.Minute)
		r.want("it works", "0:A+C+D+E 0:BAD 1:A+C+D+E 1:BAD")
		r.whole("refused")
	})
}

// TestTooMany: the exchange takes fewer streams than it says.
func TestTooMany(t *testing.T) {
	for _, most := range []int{1, 3, 7} {
		t.Run(fmt.Sprint(most), func(t *testing.T) {
			test(t, func(t *testing.T) {
				x := newExchange(t)
				x.most = most
				r := newRig(t, x, numbered(), 100*time.Millisecond)
				defer r.close()
				for i := range 10 {
					r.Add(Stream{fmt.Sprintf("S%d", i), 0})
				}
				time.Sleep(5 * time.Minute)
				for i := range 10 {
					if n := len(x.with(fmt.Sprintf("s%d@test", i))); n != 2 {
						t.Errorf("%d copies of S%d", n, i)
					}
				}
				r.inside(func() {
					if r.most > most || len(r.sockets) > 20 {
						t.Errorf("%d a socket, %d sockets", r.most, len(r.sockets))
					}
				})
				r.whole("too many")
			})
		})
	}
}

// TestSplit: the exchange breaks connections with more than some streams and
// does not say why.
func TestSplit(t *testing.T) {
	test(t, func(t *testing.T) {
		x := newExchange(t)
		x.shut = func(c *fake.Conn) bool { return len(x.subs[c]) >= 3 }
		kind := numbered()
		r := newRig(t, x, kind, 100*time.Millisecond)
		defer r.close()
		for i := range 10 {
			r.Add(Stream{fmt.Sprintf("SYMBOLWITHAVERYLONGNAME%d", i), 0}) // each in a request of its own, or two
		}
		time.Sleep(10 * time.Minute)
		for i := range 10 {
			if n := len(x.with(fmt.Sprintf("symbolwithaverylongname%d@test", i))); n != 2 {
				t.Errorf("%d copies of %d", n, i)
			}
		}
		if r.l.count(`msg="socket split"`, "reason=breaks") == 0 {
			t.Errorf("no split: %s", r.l.b.String())
		}
	})
}

// TestNetwork: everything breaks again and again. That is no reason to split.
func TestNetwork(t *testing.T) {
	test(t, func(t *testing.T) {
		r := newRig(t, newExchange(t), numbered(), 100*time.Millisecond)
		defer r.close()
		r.Add(Stream{"A", 0}, Stream{"B", 0}, Stream{"C", 0})
		time.Sleep(4 * time.Minute)
		for range 10 {
			for _, c := range r.x.alive() {
				c.Break()
			}
			time.Sleep(10 * time.Second)
		}
		time.Sleep(time.Minute)
		r.want("network", "0:A+B+C 1:A+B+C")
	})
}

// TestLostSubscription: the exchange forgets a subscription, and another one
// that we have given up it still has.
func TestLostSubscription(t *testing.T) {
	test(t, func(t *testing.T) {
		r := newRig(t, newExchange(t), numbered(), 100*time.Millisecond)
		defer r.close()
		r.Add(Stream{"A", 0}, Stream{"B", 0}, Stream{"C", 0})
		time.Sleep(4 * time.Minute)
		c := r.x.with("b@test")[0]
		r.x.see(func() {
			delete(r.x.subs[c], "b@test")
			r.x.subs[c]["d@test"] = true
		})
		time.Sleep(40 * time.Second)
		if len(r.x.with("b@test")) != 2 || len(r.x.with("d@test")) != 0 || r.l.count(`msg="subscribed again"`, "first=b@test", "missing=1") != 1 {
			t.Errorf("B %d times, D %d times: %s", len(r.x.with("b@test")), len(r.x.with("d@test")), r.l.b.String())
		}
		r.whole("a lost subscription")
		if n := len(r.x.Attempts()); n != 2 {
			t.Errorf("%d connections", n)
		}
	})
}

// at tells where the copies of a stream come from.
func (x *exchange) at(name string) string {
	var all []string
	for _, c := range x.with(name) {
		all = append(all, c.URL)
	}
	slices.Sort(all)
	return strings.Join(all, " ")
}

// fall makes an address fail, with all that is connected to it.
func (x *exchange) fall(host string) {
	x.down.Store(host, true)
	for _, c := range x.alive() {
		if c.URL == "/"+host {
			c.Break()
		}
	}
}

// TestTwoAddresses: the copies come from different addresses. When one fails,
// nothing is lost, and there are two copies again soon; when it works again,
// it is used again.
func TestTwoAddresses(t *testing.T) {
	test(t, func(t *testing.T) {
		x := newExchange(t)
		r := newRigAt(t, x, numbered(), 100*time.Millisecond, second)
		defer r.close()
		if r.limits.Streams != 1000 {
			t.Errorf("%d streams on a socket", r.limits.Streams)
		}
		r.Add(Stream{"A", 0}, Stream{"B", 0})
		time.Sleep(4 * time.Minute)
		both := "/first /second"
		for i, host := range []string{"first", "second"} {
			if at := x.at("a@test"); at != both {
				t.Errorf("before %s fails: %q", host, at)
			}
			x.fall(host)
			time.Sleep(time.Minute)
			still := "/" + []string{"second", "first"}[i]
			if at := x.at("a@test"); at != still+" "+still {
				t.Errorf("%s has failed: %q", host, at)
			}
			x.down.Delete(host)
			time.Sleep(61 * time.Minute)
		}
		if at := x.at("b@test"); at != both {
			t.Errorf("in the end: %q", at)
		}
		r.whole("an address fails")
	})
}

// TestMute: an address takes the subscription and does not send one of the
// streams. Its copies come from the other one then.
func TestMute(t *testing.T) {
	test(t, func(t *testing.T) {
		x := newExchange(t)
		x.every["b@test"] = 20 // every two seconds
		x.mute = func(c *fake.Conn, name string) bool { return c.URL == "/second" && name == "b@test" }
		r := newRigAt(t, x, numbered(), 100*time.Millisecond, second)
		defer r.close()
		r.Add(Stream{"A", 0}, Stream{"B", 0})
		time.Sleep(secondAfter + 100*time.Second)
		if at := x.at("b@test"); at != "/first /second" {
			t.Errorf("too soon: %q", at)
		}
		time.Sleep(40 * time.Second)
		if at := x.at("b@test"); at != "/first /first" {
			t.Errorf("mute at the second address: %q", at)
		}
		time.Sleep(90 * time.Minute)
		if at := x.at("b@test"); at != "/first /first" {
			t.Errorf("tried again: %q", at)
		}
		if r.l.count(`msg="mute stream"`, "stream=b@test", "streams=2") != 1 || r.l.count("why=mute") != 1 {
			t.Errorf("the log: %s", r.l.b.String())
		}
		r.whole("mute")
	})
}

// TestQuiet: streams that say little are not taken for mute ones.
func TestQuiet(t *testing.T) {
	test(t, func(t *testing.T) {
		x := newExchange(t)
		x.every["a@test"] = 700
		r := newRigAt(t, x, numbered(), 100*time.Millisecond, second)
		defer r.close()
		r.Add(Stream{"A", 0}, Stream{"B", 0})
		time.Sleep(3 * time.Hour)
		if n := r.l.count(`msg="mute stream"`); n > 0 {
			t.Errorf("mute %d times", n)
		}
		r.whole("quiet")
	})
}

// TestNoAnswer: a request on a connection that works has no answer. Another
// connection takes over.
func TestNoAnswer(t *testing.T) {
	test(t, func(t *testing.T) {
		r := newRig(t, newExchange(t), numbered(), 100*time.Millisecond)
		defer r.close()
		r.Add(Stream{"A", 0})
		time.Sleep(4 * time.Minute)
		r.x.see(func() { r.x.deaf = func(c *fake.Conn) bool { return c.N < 2 } })
		r.Add(Stream{"B", 0})
		time.Sleep(5 * time.Minute)
		if n := len(r.x.with("b@test")); n != 2 {
			t.Errorf("%d copies of B: %s", n, r.l.b.String())
		}
		r.whole("no answer")
	})
}

// TestLifetime: connections are replaced in time, never both copies of a
// stream at once, and nothing is lost. The exchange gives them 4 hours.
func TestLifetime(t *testing.T) {
	test(t, func(t *testing.T) {
		x := newExchange(t)
		r := newRig(t, x, numbered(), 5*time.Second)
		defer r.close()
		r.Add(Stream{"A", 0}, Stream{"B", 0})
		time.Sleep(14 * time.Hour)
		r.whole("lifetime")
		at := x.Attempts()
		if len(at) < 8 || len(at) > 10 || r.l.count(`msg="connection lost"`) != 0 {
			t.Errorf("%d connections, %s", len(at), r.l.b.String())
		}
		for i := range at[2:] {
			if d := at[i+2].Sub(at[i+1]); d < apart/2 {
				t.Errorf("two are replaced within %v", d)
			}
		}
	})
}

// TestApart: both copies are due at the same moment. One waits.
func TestApart(t *testing.T) {
	test(t, func(t *testing.T) {
		r := newRig(t, newExchange(t), numbered(), time.Second)
		defer r.close()
		r.Add(Stream{"A", 0}, Stream{"B", 0})
		due := func() {
			r.inside(func() {
				for _, s := range r.sockets {
					s.open[0].due = time.Now()
				}
			})
		}
		time.Sleep(30 * time.Minute)
		due()
		time.Sleep(time.Minute)
		if n := len(r.x.Attempts()); n != 2 {
			t.Errorf("%d connections, but the other copy is only 27 minutes old", n)
		}
		time.Sleep(40 * time.Minute)
		if n := len(r.x.Attempts()); n != 3 {
			t.Errorf("%d connections after the first may go", n)
		}
		time.Sleep(time.Hour)
		if n := len(r.x.Attempts()); n != 4 {
			t.Errorf("%d connections after both may", n)
		}
		time.Sleep(65 * time.Minute)
		due() // now both may go at the same moment
		time.Sleep(10 * time.Minute)
		if n := len(r.x.Attempts()); n != 5 {
			t.Errorf("%d connections, not one after the other", n)
		}
		r.whole("apart")
	})
}

// TestSparse: sockets with a few quiet streams left are given up for others.
func TestSparse(t *testing.T) {
	test(t, func(t *testing.T) {
		kind := numbered()
		kind.PerSocket = 20
		r := newRig(t, newExchange(t), kind, 2*time.Second)
		defer r.close()
		var gone []string
		for i := range 40 {
			r.Add(Stream{fmt.Sprintf("S%02d", i), 0})
			if i > 2 && i != 25 && i != 35 {
				gone = append(gone, fmt.Sprintf("S%02d", i))
			}
		}
		time.Sleep(4 * time.Minute)
		r.Remove(gone...)
		time.Sleep(time.Second)
		r.u.see(func() {
			for _, symbol := range gone {
				delete(r.u.last, symbol)
			}
		})
		time.Sleep(4 * time.Hour)
		r.want("together", "0:S00+S01+S02+S25+S35 1:S00+S01+S02+S25+S35")
		r.whole("sparse")
		if n := len(r.x.alive()); n != 2 {
			t.Errorf("%d connections", n)
		}
	})
}

// TestGone: the dispatcher adds streams to a connection that has just ended and
// does not know it yet.
func TestGone(t *testing.T) {
	test(t, func(t *testing.T) {
		r := newRig(t, newExchange(t), numbered(), 100*time.Millisecond)
		defer r.close()
		r.Add(Stream{"A", 0})
		time.Sleep(time.Minute)
		r.inside(func() {
			r.x.alive()[0].Break()
			time.Sleep(time.Second)
			r.add([]Stream{{"B", 0}})
			if r.streams["B"].copies.links != nil {
				t.Error("B is on a connection that has gone")
			}
		})
		time.Sleep(3 * time.Second)
		r.u.see(func() {
			if r.u.got["B"] < 10 {
				t.Error("B does not come")
			}
		})
	})
}

// TestForget: a stream that has been removed is forgotten, but not as long as
// something of it may be on its way; one that has come back is not.
func TestForget(t *testing.T) {
	test(t, func(t *testing.T) {
		r := newRig(t, newExchange(t), numbered(), 100*time.Millisecond)
		defer r.close()
		r.u.chaos = true
		r.Add(Stream{"A", 0}, Stream{"B", 0}, Stream{"C", 0})
		time.Sleep(time.Minute)
		r.Remove("B", "C")
		time.Sleep(forgetIn / 2)
		r.Add(Stream{"C", 0})
		see := func(when, want string) {
			t.Helper()
			var have []string
			r.inside(func() { have = slices.Sorted(maps.Keys(r.streams)) })
			named := 0
			r.names.Range(func(any, any) bool { named++; return true })
			if got := strings.Join(have, ""); got != want || named != len(want) {
				t.Errorf("%s: %s and %d names, want %s", when, got, named, want)
			}
		}
		time.Sleep(forgetIn/2 - 5*time.Second)
		see("before", "ABC")
		time.Sleep(10 * time.Second)
		see("after", "AC")
		r.Add(Stream{"B", 0})
		time.Sleep(time.Minute)
		see("again", "ABC")
		r.u.see(func() {
			if r.u.got["B"] < 1100 {
				t.Errorf("B has brought %d events", r.u.got["B"])
			}
		})
	})
}

// TestLater: only the first copy of a stream that has none goes before others.
func TestLater(t *testing.T) {
	for _, c := range []struct {
		side        int
		alive, want bool
	}{{0, false, false}, {0, true, true}, {1, false, true}, {1, true, true}} {
		x, y := &stream[event]{}, &stream[event]{}
		x.copies.links = []*link[event]{{stream: x, live: true}}
		y.copies.links = []*link[event]{{stream: y, live: c.alive}}
		s := &socket[event]{side: c.side}
		s.carries.Store(&[]*stream[event]{x, y})
		if got := s.later(); got != c.want {
			t.Errorf("%+v: %v", c, got)
		}
	}
}

// TestTotalCut: the network has been away, and there are more connections than
// may be opened in five minutes. First of all every stream gets one.
func TestTotalCut(t *testing.T) {
	test(t, func(t *testing.T) {
		const many = 180
		kind := numbered()
		kind.PerSocket = 1
		r := newRig(t, newExchange(t), kind, 10*time.Second)
		defer r.close()
		for i := range many {
			r.Add(Stream{fmt.Sprintf("S%d", i), 0})
		}
		time.Sleep(11 * time.Minute)
		if n := len(r.x.alive()); n != 2*many {
			t.Fatalf("%d connections, want %d", n, 2*many)
		}
		alive := func() (streams, copies int) {
			r.inside(func() {
				for _, x := range r.streams {
					if x.alive(nil) {
						streams++
					}
				}
				copies = len(r.x.alive())
			})
			return streams, copies
		}
		for _, c := range r.x.alive() {
			c.Break()
		}
		time.Sleep(15 * time.Second)
		if streams, _ := alive(); streams != many {
			t.Errorf("after 15 s %d of %d streams have a copy", streams, many)
		}
		time.Sleep(time.Minute)
		if _, copies := alive(); copies != 270 {
			t.Errorf("after a minute %d connections, want nine tenths of the limit", copies)
		}
		time.Sleep(5 * time.Minute)
		if streams, copies := alive(); streams != many || copies != 2*many {
			t.Errorf("later %d streams have a copy, %d connections", streams, copies)
		}
	})
}

// TestLetters: what has been sent to the dispatcher before Close, is read.
func TestLetters(t *testing.T) {
	test(t, func(t *testing.T) {
		r := newRig(t, newExchange(t), numbered(), 100*time.Millisecond)
		read := false
		r.post(func() { time.Sleep(time.Second) })
		time.Sleep(100 * time.Millisecond)
		r.post(func() { read = true })
		r.close()
		if !read || r.post(func() {}) {
			t.Errorf("read: %v, or one more is taken after Close", read)
		}
	})
}

// TestPermit: a session is closed just when the conductor gives it the right to
// connect. The conductor gets it back.
func TestPermit(t *testing.T) {
	test(t, func(t *testing.T) {
		c := conductor.New(slog.New(slog.DiscardHandler))
		defer c.Close()
		set, err := pool.Open(pool.Config{Weights: []byte(weights), Limits: []byte(limits), Log: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		f := &Feed[event]{cfg: Config{Host: "stream", Set: set, Member: c.Join("test")}}
		x := &stream[event]{f: f}
		x.copies.links = []*link[event]{{stream: x, live: true}}
		s := &socket[event]{f: f}
		s.carries.Store(&[]*stream[event]{x})
		given := 0
		for i := range 3000 {
			ctx, cancel := context.WithCancel(t.Context())
			var wg sync.WaitGroup
			wg.Go(func() {
				if done, err := s.permit(ctx, i%2 == 0); err == nil {
					given++
					done()
				}
			})
			for range i % 40 {
				runtime.Gosched()
			}
			cancel()
			wg.Wait()
			time.Sleep(300 * time.Millisecond) // the pause of the conductor
			begin := time.Now()
			done, err := s.permit(t.Context(), false)
			if err != nil || time.Since(begin) > time.Second {
				t.Fatalf("%d: %v after %v", i, err, time.Since(begin))
			}
			done()
			time.Sleep(300 * time.Millisecond)
		}
		if given == 0 || given == 3000 {
			t.Errorf("%d permits of 3000 were in time", given)
		}
	})
}

// TestPermitLater: a socket that can wait does not keep the conductor from others
// while the limit of connections is used up. When its stream loses the other copy,
// it waits no more.
func TestPermitLater(t *testing.T) {
	for _, rescue := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			c := conductor.New(slog.New(slog.DiscardHandler))
			defer c.Close()
			set, err := pool.Open(pool.Config{Weights: []byte(weights), Limits: []byte(limits), Log: slog.New(slog.DiscardHandler)})
			if err != nil {
				t.Fatal(err)
			}
			for range 270 {
				ticket, err := set.Dial(t.Context(), "stream", nil)
				if err != nil {
					t.Fatal(err)
				}
				ticket.Done(pool.Reply{Status: 101})
			}
			m := c.Join("test")
			x := &stream[event]{}
			l := &link[event]{stream: x, live: true}
			x.copies.links = []*link[event]{l}
			s := &socket[event]{f: &Feed[event]{cfg: Config{Host: "stream", Set: set, Member: m}}, side: 1}
			s.carries.Store(&[]*stream[event]{x})
			begin, got := time.Now(), make(chan time.Duration, 8)
			for range 4 { // as many as the conductor lets go together
				go func() {
					done, err := s.permit(t.Context(), false)
					if err != nil {
						t.Error(err)
					}
					got <- time.Since(begin)
					done()
				}()
			}
			time.Sleep(time.Minute)
			var free atomic.Bool
			m.Ask(conductor.Restore, func(done func()) { free.Store(true); done() })
			time.Sleep(time.Second)
			if !free.Load() {
				t.Error("the conductor is not free for others")
			}
			want := 5 * time.Minute
			if rescue {
				x.copies.Lock()
				l.live = false
				x.copies.Unlock()
				want = time.Since(begin)
			}
			for range 4 {
				if d := <-got; d < want-time.Second || d > want+5*time.Second {
					t.Errorf("rescue %v: let through after %v, want %v", rescue, d, want)
				}
			}
		})
	}
}

func TestNumber(t *testing.T) {
	for text, want := range map[string]int64{
		`{"U":1,"u":234,"x":5}`:     234,
		`{"u":0}`:                   0,
		`{"u":999999999999999999}`:  999999999999999999,
		`{"u":1000000000000000000}`: -1, // so long that it may not fit
		`{"u":"234"}`:               -1,
		`{"u":-2}`:                  -1,
		`{"u":2.5}`:                 -1,
		`{"u":2e5}`:                 -1,
		`{"u": 2}`:                  -1,
		`{"u":`:                     -1,
		`{"u":,`:                    -1,
		`{"u":25`:                   -1,
		`{"U":25}`:                  -1,
	} {
		n, ok := Number("u", 1)([]byte(text))
		if !ok {
			n = -1
		}
		if n != want {
			t.Errorf("%s: %d, want %d", text, n, want)
		}
	}
	micro := Number("E", 1000)
	if n, ok := micro([]byte(`{"E":1798027811427457,"s":"A"}`)); !ok || n != 1798027811427457000 {
		t.Errorf("%d %v", n, ok)
	}
	if n, ok := micro([]byte(`{"E":17980278114274570,"s":"A"}`)); ok {
		t.Errorf("%d is too large", n)
	}
}

// TestShutdown: the exchange warns that it is going to shut down.
func TestShutdown(t *testing.T) {
	test(t, func(t *testing.T) {
		r := newRig(t, newExchange(t), numbered(), 100*time.Millisecond)
		defer r.close()
		r.Add(Stream{"A", 0})
		time.Sleep(time.Minute)
		r.x.Last().Send(`{"e":"serverShutdown","E":1770123456789}`)
		time.Sleep(5 * time.Second)
		if n := len(r.x.Attempts()); n != 2 || len(r.x.alive()) != 1 || r.l.count("msg=replacing", "why=serverShutdown") != 1 {
			t.Errorf("%d connections: %s", n, r.l.b.String())
		}
		r.whole("shutdown")
	})
}

// TestFormat: something new in the envelope does no harm, a broken event is
// told, and so is what is missing then.
func TestFormat(t *testing.T) {
	test(t, func(t *testing.T) {
		x := newExchange(t)
		r := newRig(t, x, numbered(), time.Hour)
		defer r.close()
		r.Add(Stream{"A", 0}, Stream{"币", 0})
		time.Sleep(time.Second)
		c := x.Last()
		c.Send(`{"stream":"a@test","data":{"U":1,"u":1,"p":0}}`)
		c.Send(`{"stream":"a@test","data":{"U":2,"u":2,"p":0},"new":{"x":1}}`)
		c.Send(`{"data":{"U":3,"u":3,"p":0},"stream":"a@test"}`)
		c.Send(`{"stream":"\u5e01@test","data":{"U":5,"u":5,"p":0}}`)
		c.Send(`{"stream":"a@test","data":{"U":4,"u":"four","p":0}}`)
		c.Send(`{"stream":"nobody@test","data":{"U":4,"u":4,"p":0}}`)
		c.Send(`not json`)
		c.Send(`{"stream":"a@test","data":{"U":5,"u":5,"p":0}}`)
		time.Sleep(time.Second)
		r.u.see(func() {
			if r.u.got["A"] != 4 || r.u.got["币"] != 1 || r.u.gaps != 1 || r.u.lost["A"] != 1 {
				t.Errorf("got %v, %d gaps", r.u.got, r.u.gaps)
			}
		})
		if n := r.l.count("level=ERROR", `msg="unexpected format"`); n != 2 {
			t.Errorf("%d errors: %s", n, r.l.b.String())
		}
	})
}

// TestSilent: a stream with an event in a blue moon. Whenever there was no copy,
// the user is told that something may be missing.
func TestSilent(t *testing.T) {
	test(t, func(t *testing.T) {
		kind := numbered()
		kind.Silent = true
		x := newExchange(t)
		r := newRig(t, x, kind, time.Hour)
		defer r.close()
		r.Add(Stream{"A", 0})
		time.Sleep(10 * time.Minute)
		r.lost("at the beginning", 1)
		x.alive()[0].Break()
		time.Sleep(time.Minute)
		r.lost("one breaks", 1)
		for _, c := range x.alive() {
			c.Mute()
		}
		time.Sleep(time.Minute)
		r.lost("both go silent", 2)
	})
}

// TestUnbroken: neither a new connection nor the loss of a copy breaks a stream;
// the loss of both does.
func TestUnbroken(t *testing.T) {
	test(t, func(t *testing.T) {
		x := newExchange(t)
		r := newRig(t, x, numbered(), time.Second)
		defer r.close()
		is := func(when string, from, to time.Time, want bool) {
			t.Helper()
			if r.Unbroken("A", from, to) != want {
				t.Errorf("%s: unbroken is not %v", when, want)
			}
		}
		is("before Add", time.Now(), time.Now(), false)
		r.Add(Stream{"A", 0})
		time.Sleep(10 * time.Minute)
		from := time.Now()
		is("the time to come", from, from.Add(time.Minute), false)
		for i := range 3 {
			x.alive()[0].Break()
			time.Sleep(10 * time.Minute)
			is(fmt.Sprintf("%d copies lost", i+1), from, time.Now().Add(-5*time.Second), true)
		}
		time.Sleep(3 * 24 * time.Hour)
		is("days", from, time.Now().Add(-5*time.Second), true)
		if r.Unbroken("B", from, from) {
			t.Error("a stream that is not there")
		}
		cut := time.Now()
		for _, c := range x.alive() {
			c.Mute()
		}
		time.Sleep(time.Minute)
		is("both have gone", cut.Add(-time.Minute), time.Now().Add(-5*time.Second), false)
		is("since then", cut.Add(50*time.Second), time.Now().Add(-5*time.Second), true)
	})
}

// TestTight: the machine runs short of memory. The second copies of prices go,
// those of trades stay, and later all is as before. It is not parallel to the
// others: the limit of memory is that of the process.
func TestTight(t *testing.T) {
	for _, newest := range []bool{true, false} {
		t.Run(fmt.Sprintf("newest %v", newest), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				kind := numbered()
				kind.Newest = newest
				kind.PerSocket = 2
				r := newRig(t, newExchange(t), kind, 100*time.Millisecond)
				defer r.close()
				r.u.chaos = newest // nobody is told of a gap in prices
				r.Add(Stream{"A", 0}, Stream{"B", 0}, Stream{"C", 0}, Stream{"D", 0})
				time.Sleep(5 * time.Minute)
				copies := func(when string, second int) {
					t.Helper()
					l := r.layout()
					if n := strings.Count(l, "0:"); n != 2 || strings.Count(l, "1:") != second {
						t.Errorf("%s: %s, want %d sockets with second copies", when, l, second)
					}
				}
				copies("before", 2)
				old := debug.SetMemoryLimit(1 << 20) // the process has more than that
				time.Sleep(10 * time.Second)
				tight := 2
				if newest {
					tight = 0
				}
				copies("tight", tight)
				// What has no copy left does not wait for better times, even if
				// it has started to.
				attempts := len(r.x.Attempts())
				open := r.x.alive()
				for i := range open {
					open[len(open)-1-i].Break()
					time.Sleep(50 * time.Millisecond)
				}
				time.Sleep(150 * time.Millisecond)
				if n := len(r.x.Attempts()) - attempts; n != len(open) {
					t.Errorf("%d attempts for %d sockets", n, len(open))
				}
				time.Sleep(3 * time.Second)
				if n := len(r.x.with("a@test")); n < 1 {
					t.Error("no copy comes back")
				}
				debug.SetMemoryLimit(old)
				time.Sleep(5 * time.Minute)
				copies("still careful", tight)
				time.Sleep(10 * time.Minute)
				copies("after", 2)
			})
		})
	}
}

// TestTightAlone: the machine is short of memory, but the second copy is the
// only one. It stays.
func TestTightAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newExchange(t)
		var shut atomic.Bool
		x.Accept = func(int) (int, http.Header, string) {
			if shut.Load() {
				return 503, nil, ""
			}
			return 101, nil, ""
		}
		kind := numbered()
		kind.Newest = true
		r := newRig(t, x, kind, 100*time.Millisecond)
		defer r.close()
		r.Add(Stream{"A", 0})
		time.Sleep(5 * time.Minute)
		shut.Store(true)
		x.alive()[0].Break()
		synctest.Wait() // at the same moment, the feed might not know yet that the other copy is gone
		defer debug.SetMemoryLimit(debug.SetMemoryLimit(1 << 20))
		time.Sleep(10 * time.Second)
		if n := len(x.with("a@test")); n != 1 {
			t.Errorf("%d copies", n)
		}
	})
}

// TestChaos: connections break, go silent, fall behind, and are refused, loads
// change, streams come and go, all at random. What is lost, is told, and
// nothing is lost while one copy is well. In the end all is in order.
func TestChaos(t *testing.T) {
	n := *seeds
	if n == 0 {
		n = 16
	}
	for seed := *firstSeed; seed < *firstSeed+n; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			test(t, func(t *testing.T) { chaos(t, seed) })
		})
	}
}

func chaos(t *testing.T, seed uint64) {
	r := rand.New(rand.NewPCG(seed, 7))
	var mu sync.Mutex
	luck := rand.New(rand.NewPCG(seed, 9)) // of the server
	var calm atomic.Bool
	chance := func(n int) bool {
		mu.Lock()
		defer mu.Unlock()
		return !calm.Load() && luck.IntN(n) == 0
	}
	// Only one copy at a time is hurt in half of the runs: then nothing may be
	// lost, except when the streams come and go.
	gentle := r.IntN(2) == 0
	x := newExchange(t)
	x.Handshake = r.N(time.Second)
	x.Accept = func(int) (int, http.Header, string) {
		switch {
		case chance(8):
			return 0, nil, ""
		case chance(12):
			return 503, nil, ""
		}
		return 101, nil, ""
	}
	x.deaf = func(*fake.Conn) bool { return chance(25) }
	x.shut = func(*fake.Conn) bool { return !gentle && chance(25) }
	kind := numbered()
	kind.PerSocket = 3 + r.IntN(5)
	to := session.Address{}
	if r.IntN(2) == 0 {
		to = second
	}
	f := newRigAt(t, x, kind, 200*time.Millisecond, to)
	f.u.chaos = true

	names := []string{"A", "B", "C", "D", "E", "F", "G", "H", "I", "J"}
	in := map[string]bool{}
	for _, name := range names[:7] {
		f.Add(Stream{name, float64(r.IntN(6000))})
		in[name] = true
	}
	var hurt time.Time
	for range 60 {
		time.Sleep(r.N(40 * time.Second))
		open := x.alive()
		if len(open) == 0 {
			continue
		}
		c := open[r.IntN(len(open))]
		what := r.IntN(9)
		if gentle && (what < 4 || what == 8) {
			// Not before all have two copies again, those with the least lag.
			well := time.Since(hurt) > 2*time.Minute
			for name := range in {
				at := x.at(strings.ToLower(name) + "@test")
				well = well && strings.Contains(at, " ") && (what < 8 || strings.Contains(at, "/first") && strings.Contains(at, "/second"))
			}
			if !well {
				continue
			}
			hurt = time.Now()
		}
		switch what {
		case 0, 1:
			c.Break()
		case 2:
			c.Mute()
		case 3:
			c.Shut(1001)
		case 4, 5:
			lag := r.N(1500 * time.Millisecond)
			c.Lag(lag)
			time.Sleep(r.N(20 * time.Second))
			c.Lag(0)
		case 6:
			x.see(func() { x.size[strings.ToLower(names[r.IntN(len(names))])+"@test"] = r.IntN(1800) })
		case 8: // an address fails for a while, and then the copies are elsewhere
			host := []string{"first", "second"}[r.IntN(2)]
			if to.URL == "" {
				continue
			}
			x.fall(host)
			time.Sleep(r.N(5 * time.Minute))
			x.down.Delete(host)
			hurt = time.Now()
		case 7:
			if gentle {
				continue
			}
			name := names[r.IntN(len(names))]
			if in[name] {
				f.Remove(name)
				delete(in, name)
			} else {
				f.Add(Stream{name, 0})
				in[name] = true
			}
		}
	}
	if gentle {
		f.u.see(func() {
			if f.u.gaps > 0 {
				t.Errorf("%d gaps, though one copy was always there; lost %v", f.u.gaps, f.u.lost)
			}
		})
	}

	calm.Store(true)
	x.see(func() { clear(x.size) })
	time.Sleep(13 * time.Minute)
	before := map[string]int{}
	f.u.see(func() { before = maps.Clone(f.u.got) })
	time.Sleep(10 * time.Second)
	f.u.see(func() {
		for _, name := range names {
			n := f.u.got[name] - before[name]
			if copies := len(x.with(strings.ToLower(name) + "@test")); in[name] && (n < 49 || n > 51 || copies < 2) || !in[name] && (n > 0 || copies > 0) {
				t.Errorf("%s: %d events in 10 s of 50 in %d copies; wanted: %v", name, n, copies, in[name])
			}
		}
	})
	f.inside(func() {
		for _, s := range f.sockets {
			if len(s.places) == 0 || len(s.open) != 1 || len(*s.carries.Load()) != len(s.places) {
				t.Errorf("socket %d has %d streams, %d connections", s.number, len(s.places), len(s.open))
			}
			for _, p := range s.places {
				if p.stream.seats[s.side].place != p && (f.move == nil || f.move.to != p) {
					t.Errorf("socket %d has %s, which does not know of it", s.number, p.stream.symbol)
				}
			}
		}
		if n := len(x.alive()); n != len(f.sockets) && f.move == nil {
			t.Errorf("%d connections of %d sockets", n, len(f.sockets))
		}
	})
	if n := f.l.count("level=ERROR"); n > 0 {
		t.Errorf("%d errors: %s", n, f.l.b.String())
	}
	f.close()
	t.Logf("%d connections, %d moves, %d failed, %d events waited, %d gaps, gentle: %v",
		len(x.Attempts()), f.l.count("msg=moved"), f.l.count(`msg="move failed"`), f.waited.Load(), f.gaps.Load(), gentle)
}

// TestClose: Close comes at any moment.
func TestClose(t *testing.T) {
	for i, after := range []time.Duration{0, 100 * time.Millisecond, 250 * time.Millisecond, time.Second, secondAfter, secondAfter + 300*time.Millisecond, 4*time.Minute + 20*time.Second} {
		t.Run(after.String(), func(t *testing.T) {
			test(t, func(t *testing.T) {
				x := newExchange(t)
				x.size["b@test"] = 350 // it is going to move
				if i%2 == 1 {
					x.Handshake = 2 * time.Second
				}
				r := newRig(t, x, numbered(), 50*time.Millisecond)
				r.Add(Stream{"A", 0}, Stream{"B", 0}, Stream{"C", 0})
				time.Sleep(after)
				r.close()
				r.Add(Stream{"D", 0}) // does nothing
				time.Sleep(time.Hour)
				if n := len(x.alive()); n != 0 {
					t.Errorf("%d connections are open", n)
				}
			})
		})
	}
}

// BenchmarkMessage: what an event costs: the first copy and the second one.
func BenchmarkMessage(b *testing.B) {
	for _, repeat := range []bool{false, true} {
		b.Run(fmt.Sprintf("repeat %v", repeat), func(b *testing.B) {
			f := &Feed[event]{kind: numbered(), begin: time.Now(), log: slog.New(slog.DiscardHandler), emit: func(*event) {}}
			f.kind.Apart = 1
			x := &stream[event]{f: f, symbol: "A", name: "a@test"}
			x.last.Store(none)
			x.renew()
			s := &socket[event]{f: f, lines: map[*session.Conn]*line[event]{}}
			c := &session.Conn{}
			l := &line[event]{socket: s, conn: c}
			k := &link[event]{stream: x, place: &place[event]{}, pace: &pace{}}
			x.attach(k)
			l.table.Store(&map[string]*link[event]{"a@test": k})
			s.lines[c] = l
			msgs := make([][]byte, b.N)
			for i := range msgs {
				n := i + 1
				if repeat {
					n = 1
				}
				msgs[i] = fmt.Appendf(nil, `{"stream":"a@test","data":{"U":%d,"u":%d,"p":0,"E":1770123456789012,"s":"BTCUSDT","x":"0.00012300","y":"71234.56000000"}}`, n, n)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for _, msg := range msgs {
				s.Message(c, msg)
			}
		})
	}
}
