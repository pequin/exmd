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
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/market"
)

// event is what the streams of the tests bring: {"U":1,"u":3,"p":0}, and "l" if
// it has a lane.
type event struct {
	symbol string
	order  Order
}

var eventFields = wire.Need("U", "u", "p").May("l")

func readEvent(r *wire.Reader, symbol string, e *event) {
	*e = event{symbol: symbol}
	for name := range r.Object(eventFields) {
		switch name {
		case "U":
			e.order.First = r.Int()
		case "u":
			e.order.Last = r.Int()
		case "p":
			e.order.Prev = r.Int()
		case "l":
			e.order.Lane = string(r.Text())
		}
	}
}

func text(o Order) string {
	if o.Lane != "" {
		return fmt.Sprintf(`{"U":%d,"u":%d,"p":%d,"l":%q}`, o.First, o.Last, o.Prev, o.Lane)
	}
	return fmt.Sprintf(`{"U":%d,"u":%d,"p":%d}`, o.First, o.Last, o.Prev)
}

var testKind = Kind[event]{Suffix: "@test", Read: readEvent, Order: func(e *event) Order { return e.order }, Apart: 1, PerSocket: 100}

// pace is a connection as a stream sees it.
type pace struct{ settled, behind atomic.Int64 }

func (p *pace) settle(t time.Time) { p.settled.Store(t.UnixNano()) }
func (p *pace) Settled(t time.Time) bool {
	return p.settled.Load()-t.UnixNano() >= int64(250*time.Millisecond)
}
func (p *pace) Behind() time.Duration { return time.Duration(p.behind.Load()) }

// joint is a stream without a feed around it.
type joint struct {
	t *testing.T
	x *stream[event]
	f *Feed[event]

	mu   sync.Mutex
	got  []Order
	gaps []market.Gap
}

func newJoint(t *testing.T, kind Kind[event]) *joint {
	j := &joint{t: t}
	j.f = &Feed[event]{kind: kind, begin: time.Now(), log: slog.New(slog.DiscardHandler)}
	j.f.emit = func(e *event) {
		j.mu.Lock()
		defer j.mu.Unlock()
		if e.symbol != "BTCUSDT" {
			t.Errorf("symbol %q", e.symbol)
		}
		j.got = append(j.got, e.order)
	}
	j.f.gap = func(g market.Gap) {
		j.mu.Lock()
		defer j.mu.Unlock()
		j.gaps = append(j.gaps, g)
	}
	j.x = &stream[event]{f: j.f, symbol: "BTCUSDT", name: "btcusdt@test", lane: lane[event]{symbol: "BTCUSDT"}}
	j.x.last.Store(none)
	j.x.renew()
	return j
}

func (j *joint) copy() (*link[event], *pace) {
	p := &pace{}
	l := &link[event]{stream: j.x, pace: p}
	j.x.attach(l)
	return l, p
}

func (j *joint) take(l *link[event], o Order) {
	e := event{"BTCUSDT", o}
	if o.Lane == "" && j.x.repeated(o.Last) { // no Key with lanes
		return
	}
	data := []byte(text(o))
	j.x.take(l, o, &e, data)
	clear(data) // it is not ours any more
}

// see checks what has been given out since the last time.
func (j *joint) see(what string, got []int64, gaps ...market.Gap) {
	j.t.Helper()
	synctest.Wait()
	j.mu.Lock()
	defer j.mu.Unlock()
	var last []int64
	for _, o := range j.got {
		last = append(last, o.Last)
	}
	for i := range gaps {
		if gaps[i].Symbol == "" {
			gaps[i].Symbol = "BTCUSDT"
		}
	}
	if !slices.Equal(last, got) || !slices.Equal(j.gaps, gaps) {
		j.t.Errorf("%s: %v with gaps %v, want %v with %v", what, last, j.gaps, got, gaps)
	}
	j.got, j.gaps = nil, nil
}

func one(n int64) Order { return Order{First: n, Last: n} }

func TestMerge(t *testing.T) {
	run := func(name string, kind Kind[event], f func(t *testing.T, j *joint)) {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { f(t, newJoint(t, kind)) })
		})
	}
	run("the first copy wins", testKind, func(t *testing.T, j *joint) {
		a, _ := j.copy()
		b, _ := j.copy()
		for i := range int64(4) {
			j.take(a, one(10+i))
		}
		j.take(b, one(10))
		j.take(b, one(13))
		j.take(b, one(14))
		j.take(a, one(14))
		j.see("two copies", []int64{10, 11, 12, 13, 14})
	})
	run("nobody else can bring it", testKind, func(t *testing.T, j *joint) {
		a, _ := j.copy()
		j.take(a, one(1))
		j.take(a, one(5))
		j.take(a, one(6))
		j.see("a hole", []int64{1, 5, 6}, market.Gap{After: 1, Next: 5})
	})
	run("a copy that is late brings it", testKind, func(t *testing.T, j *joint) {
		a, _ := j.copy()
		b, _ := j.copy()
		j.take(a, one(1))
		j.take(b, one(4))
		j.take(b, one(5))
		j.take(b, one(4)) // held already
		j.see("waits", []int64{1})
		time.Sleep(time.Second)
		j.take(a, one(2))
		j.see("one of two", []int64{2})
		j.take(a, one(3))
		j.see("all", []int64{3, 4, 5})
		time.Sleep(10 * time.Second)
		j.see("later", nil)
	})
	run("the other copy has not got it either", testKind, func(t *testing.T, j *joint) {
		a, _ := j.copy()
		b, _ := j.copy()
		j.take(a, one(1))
		j.take(b, one(4))
		j.take(a, one(5))
		j.see("both ahead of the hole", []int64{1, 4, 5}, market.Gap{After: 1, Next: 4})
	})
	run("all has come and it was not there", testKind, func(t *testing.T, j *joint) {
		a, at := j.copy()
		b, _ := j.copy()
		j.take(a, one(1))
		j.take(b, one(4))
		at.settle(time.Now().Add(200 * time.Millisecond))
		time.Sleep(500 * time.Millisecond)
		j.see("servers differ", []int64{1})
		at.settle(time.Now())
		time.Sleep(look)
		j.see("settled", []int64{4}, market.Gap{After: 1, Next: 4})
	})
	run("the other copy breaks", testKind, func(t *testing.T, j *joint) {
		a, _ := j.copy()
		b, _ := j.copy()
		j.take(a, one(1))
		j.take(b, one(4))
		j.x.detach(a)
		time.Sleep(look)
		j.see("alone", []int64{1, 4}, market.Gap{After: 1, Next: 4})
	})
	run("patience ends", testKind, func(t *testing.T, j *joint) {
		a, _ := j.copy()
		b, _ := j.copy()
		j.take(a, one(1))
		j.take(b, one(4))
		time.Sleep(patience - look)
		j.see("not yet", []int64{1})
		time.Sleep(2 * look)
		j.see("now", []int64{4}, market.Gap{After: 1, Next: 4})
	})
	run("two holes", testKind, func(t *testing.T, j *joint) {
		a, _ := j.copy()
		b, bt := j.copy()
		c, _ := j.copy()
		j.take(a, one(1))
		j.take(a, one(9)) // it has lost 2 to 8
		time.Sleep(time.Second)
		bt.settle(time.Now())
		j.take(c, one(20))
		j.x.detach(c)
		j.see("b has not got it, c is ahead", []int64{1, 9}, market.Gap{After: 1, Next: 9})
		time.Sleep(time.Second)
		for i := range int64(11) { // b was only late
			j.take(b, one(9+i))
		}
		j.see("the second hole is filled", []int64{10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20})
	})
	run("diffs", testKind, func(t *testing.T, j *joint) {
		a, _ := j.copy()
		j.take(a, Order{First: 1, Last: 5})
		j.take(a, Order{First: 6, Last: 6})
		j.take(a, Order{First: 5, Last: 9}) // cut in another way, but nothing is missing
		j.take(a, Order{First: 30, Last: 40, Prev: 9})
		j.take(a, Order{First: 41, Last: 50, Prev: 40})
		j.take(a, Order{First: 51, Last: 60, Prev: 55})
		j.see("by Prev where it is", []int64{5, 6, 9, 40, 50, 60}, market.Gap{After: 50, Next: 51})
	})
	newest := testKind
	newest.Newest, newest.Apart = true, 10
	run("newest", newest, func(t *testing.T, j *joint) {
		a, _ := j.copy()
		b, _ := j.copy()
		j.take(a, one(100))
		j.take(b, one(103))
		j.take(b, one(210))
		j.take(a, one(200))
		j.take(a, one(300))
		j.see("no waiting", []int64{100, 210, 300})
	})
	silent := testKind
	silent.Silent = true
	lane := func(name string, n int64) Order { return Order{First: n, Last: n, Lane: name} }
	run("lanes", newest, func(t *testing.T, j *joint) {
		a, _ := j.copy()
		b, _ := j.copy()
		j.take(a, lane("x", 100))
		j.take(a, lane("y", 100)) // at the same time
		j.take(a, lane("z", 95))
		j.take(b, lane("y", 100)) // the other copy in another order
		j.take(b, lane("z", 95))
		j.take(b, lane("x", 109)) // not Apart
		j.see("each by itself", []int64{100, 100, 95})
		j.take(b, lane("z", 105))
		j.take(b, lane("x", 110))
		j.take(a, lane("x", 100))
		j.see("newer", []int64{105, 110})
		time.Sleep(2 * idle)
		for range 2 * proof {
			j.take(b, lane("z", 105)) // behind the others, but no older than the last z
		}
		j.see("a repeat much later", nil)
		j.x.renew()
		j.take(a, lane("x", 50))
		j.see("the past is forgotten", []int64{50})
	})
	run("lanes that count", testKind, func(t *testing.T, j *joint) {
		a, at := j.copy()
		b, bt := j.copy()
		j.take(a, lane("x", 10))
		j.take(a, lane("y", 500))
		j.take(b, lane("y", 500))
		j.take(b, lane("x", 10))
		j.take(b, lane("x", 11))
		j.see("every one by itself", []int64{10, 500, 11})
		j.take(a, lane("x", 13)) // b may bring 12
		j.take(a, lane("y", 501))
		j.take(a, lane("y", 503))
		j.see("one does not wait for the other", []int64{501})
		j.take(b, lane("x", 12))
		j.see("one is whole", []int64{12, 13})
		at.settle(time.Now().Add(time.Second))
		bt.settle(time.Now().Add(time.Second))
		time.Sleep(2 * look)
		j.see("the other is not", []int64{503}, market.Gap{Symbol: "y", After: 501, Next: 503})
		time.Sleep(time.Second) // it is not known any more what they have brought
		j.take(b, lane("y", 505))
		j.see("one may fill it", nil)
		j.take(a, lane("y", 505))
		time.Sleep(look)
		j.see("both have passed it", []int64{505}, market.Gap{Symbol: "y", After: 503, Next: 505})
		for i := range 2 * idle / time.Second { // y goes on, x is quiet
			time.Sleep(time.Second)
			j.take(a, lane("y", 506+int64(i)))
		}
		j.got = nil
		for i := range int64(proof) {
			j.take(a, lane("x", 1+i))
		}
		j.see("x starts anew", []int64{proof}, market.Gap{Symbol: "x", After: 13, Next: proof})
		j.take(a, lane("z", 7))
		j.see("a new one", []int64{7})
		for i := range int64(2 * proof) {
			j.take(b, lane("y", 510+i)) // b is late, and y has just had a newer one
		}
		j.see("repeats", nil)
	})
	run("silent lanes", silent, func(t *testing.T, j *joint) {
		a, _ := j.copy()
		j.x.confirm(a)
		j.take(a, lane("x", 10))
		j.x.detach(a)
		a, _ = j.copy()
		j.x.confirm(a)
		j.see("no number stands for all", []int64{10}, market.Gap{After: none}, market.Gap{After: none})
		j.take(a, lane("x", 12))
		time.Sleep(patience)
		j.see("the one that has a hole", []int64{12}, market.Gap{Symbol: "x", After: 10, Next: 12})
	})
	silent.Newest = true // the numbers are times, so that of any lane tells since when
	run("silent lanes of times", silent, func(t *testing.T, j *joint) {
		a, _ := j.copy()
		j.x.confirm(a)
		j.take(a, lane("x", 10))
		j.take(a, lane("y", 12))
		j.x.detach(a)
		a, _ = j.copy()
		j.x.confirm(a)
		j.see("since the last one", []int64{10, 12}, market.Gap{After: none}, market.Gap{After: 12})
	})
	silent.Newest = false
	run("void", testKind, func(t *testing.T, j *joint) {
		a, _ := j.copy()
		b, _ := j.copy()
		void := func(n int64) Order { return Order{First: n, Last: n, Void: true} }
		j.take(a, void(1))
		j.take(a, one(2))
		j.take(a, void(3))
		j.take(b, void(3))
		j.take(a, one(4))
		j.see("not given out, not missing", []int64{2, 4})
		j.take(b, one(7))
		j.take(b, void(8))
		j.take(b, one(9))
		j.see("waiting", nil)
		j.take(a, one(5))
		j.take(a, void(6))
		j.see("after it has waited", []int64{5, 7, 9})
		if n := j.f.events.Load(); n != 5 {
			t.Errorf("%d events", n)
		}
		time.Sleep(2 * idle)
		for range 2 * proof {
			j.take(a, void(0))
		}
		j.take(a, one(10))
		j.see("no new beginning", []int64{10})
	})
	run("numbers start anew", testKind, func(t *testing.T, j *joint) {
		a, at := j.copy()
		j.take(a, one(1000))
		time.Sleep(idle - time.Second)
		for i := range int64(10) {
			j.take(a, one(1+i))
		}
		time.Sleep(2 * time.Second)
		at.behind.Store(int64(time.Minute))
		for i := range int64(10) {
			j.take(a, one(11+i))
		}
		at.behind.Store(int64(0))
		j.take(a, one(21))
		j.take(a, one(1000)) // one repeat, and it is not in a row
		j.take(a, one(22))
		j.take(a, one(23))
		j.see("not sure", []int64{1000})
		j.take(a, one(24))
		j.take(a, one(25))
		j.see("anew", []int64{24, 25}, market.Gap{After: 1000, Next: 24})
	})
	run("anew for the newest", newest, func(t *testing.T, j *joint) {
		a, _ := j.copy()
		j.take(a, one(1000))
		time.Sleep(idle)
		for i := range int64(4) {
			j.take(a, one(100+i*10))
		}
		j.see("no gap", []int64{1000, 120, 130})
	})
	run("silent", silent, func(t *testing.T, j *joint) {
		a, _ := j.copy()
		b, _ := j.copy()
		j.x.confirm(a)
		j.x.confirm(a)
		j.see("the beginning", nil, market.Gap{After: none})
		j.x.confirm(b)
		j.take(a, one(7))
		j.x.detach(a)
		a, _ = j.copy()
		j.x.confirm(a)
		j.x.detach(b)
		j.see("one is always there", []int64{7})
		j.x.detach(a)
		j.x.confirm(a) // too late
		b, _ = j.copy()
		j.see("none is", nil)
		j.x.confirm(b)
		j.see("one is back", nil, market.Gap{After: 7})
		j.x.renew()
		j.x.confirm(b)
		j.x.detach(b)
		b, _ = j.copy()
		j.x.confirm(b)
		j.see("removed and added", nil, market.Gap{After: none})
		j.take(b, one(3))
		j.see("the past is forgotten", []int64{3})
	})
	run("silent, and found out late", silent, func(t *testing.T, j *joint) {
		a, at := j.copy()
		b, bt := j.copy()
		j.x.confirm(a)
		time.Sleep(time.Minute)
		at.settle(time.Now().Add(time.Second))
		j.x.confirm(b)
		bt.settle(time.Now().Add(-time.Second))
		j.take(a, one(7))
		if j.x.detach(a) { // b has worked before a went; whether b still does is another question
			t.Error("a hole when a went")
		}
		time.Sleep(time.Second)
		a, _ = j.copy()
		j.x.confirm(a)
		j.see("so far", []int64{7}, market.Gap{After: none})
		if !j.x.detach(b) { // it was dead before a came back
			t.Error("no hole between b and a")
		}
		c, _ := j.copy()
		j.x.confirm(c)
		if j.x.detach(c) || j.x.detach(c) {
			t.Error("a hole, though a is older")
		}
	})
	run("unbroken", testKind, func(t *testing.T, j *joint) {
		begin := time.Now()
		is := func(what string, from, to time.Time, want bool) {
			t.Helper()
			if got := j.x.unbroken(from, to, true); got != want {
				t.Errorf("%s: unbroken %v", what, got)
			}
		}
		at := func(s int) time.Time { return begin.Add(time.Duration(s) * time.Second) }
		is("no copy", at(0), at(0), false)
		a, ap := j.copy()
		a.heard.Store(true)
		ap.settle(at(1000))
		is("not confirmed", at(0), at(1), false)
		time.Sleep(10 * time.Second)
		j.x.confirm(a) // 10
		ap.settle(at(15))
		is("before the first copy", at(9), at(12), false)
		is("one copy", at(10), at(14), true)
		is("not up to date yet", at(10), at(15), false)
		time.Sleep(10 * time.Second)
		b, bp := j.copy()
		b.heard.Store(true)
		j.x.confirm(b) // 20
		bp.settle(at(30))
		is("the first has gone silent before the second came", at(10), at(25), false)
		is("the second alone", at(20), at(25), true)
		ap.settle(at(21))
		is("one hands over to the other", at(10), at(25), true)
		time.Sleep(10 * time.Second)
		c, cp := j.copy()
		c.heard.Store(true)
		j.x.confirm(c) // 30
		bp.settle(at(31))
		cp.settle(at(40))
		is("and that to a third", at(10), at(39), true)
		j.x.detach(a)
		is("the first has gone", at(10), at(39), true)
		j.x.detach(b)
		is("the second too", at(10), at(39), true)
		is("still not before", at(9), at(39), false)
		time.Sleep(10 * time.Second)
		d, dp := j.copy()
		j.x.confirm(d) // 40
		dp.settle(at(50))
		j.x.detach(c) // it was up to date until 40, not when d came
		is("nobody knows", at(35), at(45), false)
		is("the last alone has brought nothing", at(40), at(45), false)
		if !j.x.unbroken(at(40), at(45), false) {
			t.Error("the exchange could have sent something over the last one")
		}
		d.heard.Store(true)
		is("now it has", at(40), at(45), true)
		j.x.detach(d)
		is("no copy any more", at(40), at(45), false)
	})
	run("unbroken, but a copy was given up", testKind, func(t *testing.T, j *joint) {
		begin := time.Now()
		a, ap := j.copy()
		b, bp := j.copy()
		a.heard.Store(true)
		b.heard.Store(true)
		j.x.confirm(a)
		j.x.confirm(b)
		time.Sleep(10 * time.Second)
		j.take(a, one(100))
		j.take(b, one(100))
		j.x.detach(a)
		time.Sleep(time.Second)
		a, ap = j.copy() // it has come back after a while, and b is late
		a.heard.Store(true)
		j.x.confirm(a)
		j.take(a, one(105))
		time.Sleep(patience + look)
		j.see("nobody waits any longer", []int64{100, 105}, market.Gap{After: 100, Next: 105})
		j.take(b, one(101)) // too late
		ap.settle(time.Now().Add(time.Second))
		bp.settle(time.Now().Add(time.Second))
		if j.x.unbroken(begin.Add(10*time.Second), time.Now(), true) {
			t.Error("b has brought what was missing, and we say that the exchange has not sent it")
		}
	})
	run("removed", testKind, func(t *testing.T, j *joint) {
		a, _ := j.copy()
		b, _ := j.copy()
		j.take(a, one(1))
		j.take(b, one(3))
		j.x.wanted.Store(false)
		j.take(a, one(2))
		time.Sleep(time.Minute)
		j.see("nothing more", []int64{1})
		j.x.renew()
		j.take(a, one(2))
		j.see("added again", []int64{2})
	})
	run("closed", testKind, func(t *testing.T, j *joint) {
		a, _ := j.copy()
		b, _ := j.copy()
		j.take(a, one(1))
		j.take(b, one(3))
		j.f.closed.Store(true)
		j.take(a, one(2))
		time.Sleep(time.Minute)
		j.see("nothing more", []int64{1})
	})
}

// TestOldLanes: what has brought nothing for a week is forgotten when something
// new comes, and nothing else is.
func TestOldLanes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j := newJoint(t, testKind)
		l, _ := j.copy()
		in := func(lane string, n int64) { j.take(l, Order{First: n, Last: n, Lane: lane}) }
		in("OLD", 1)
		in("QUIET", 1)
		time.Sleep(laneFor / 2)
		in("QUIET", 2)
		time.Sleep(laneFor/2 - time.Minute)
		in("NEW", 1)
		if n := len(j.x.lanes); n != 3 {
			t.Errorf("%d lanes before the week is over, want 3", n)
		}
		time.Sleep(laneEvery)
		in("NEW", 2)
		in("NEWER", 1)
		if n := len(j.x.lanes); n != 3 || j.x.lanes["OLD"] != nil {
			t.Errorf("%d lanes after it, want 3 without OLD", n)
		}
		j.see("all", []int64{1, 1, 2, 1, 2, 1})
		in("QUIET", 3)
		in("OLD", 7) // nobody knows any more what was before it
		j.see("later", []int64{3, 7})
	})
}

var (
	firstSeed = flag.Uint64("first", 0, "the first seed of the models")
	seeds     = flag.Uint64("seeds", 0, "how many seeds the models try; 0: as many as is quick")
)

// TestMergeModel: an exchange of several servers, each a little late in its own
// way, sends events to every open copy. A copy delivers in order, with a delay
// that wanders, and may break with all that is on its way. Whatever has come
// over any copy must be given out, once and in order, and whatever is missing
// must be told.
func TestMergeModel(t *testing.T) {
	const groups = 16
	n := *seeds
	if n == 0 {
		n = 1600
	}
	var held, breaks, told atomic.Int64
	t.Run("all", func(t *testing.T) {
		for group := range uint64(groups) {
			t.Run("", func(t *testing.T) {
				t.Parallel()
				for seed := *firstSeed + group; seed < *firstSeed+n; seed += groups {
					synctest.Test(t, func(t *testing.T) { mergeModel(t, seed, &held, &breaks, &told) })
				}
			})
		}
	})
	t.Logf("%d runs, %d breaks, %d events waited, %d gaps", n, breaks.Load(), held.Load(), told.Load())
	if held.Load() == 0 || breaks.Load() == 0 || told.Load() == 0 {
		t.Error("the model is too kind")
	}
}

func mergeModel(t *testing.T, seed uint64, held, breaks, told *atomic.Int64) {
	r := rand.New(rand.NewPCG(seed, 1))
	type message struct {
		at    time.Time
		order Order
		ping  time.Time // or it is the Pong to this
	}
	type copy struct {
		l       *link[event]
		p       *pace
		queue   []message
		skew    time.Duration // of its server
		delay   time.Duration
		arrives time.Time // the last message
	}
	j := newJoint(t, testKind)
	j.f.gap = func(g market.Gap) { // in order with the events
		o := Order{Last: g.Next - 1, Prev: -1 - g.After}
		if g.Symbol != "BTCUSDT" {
			o.Lane = g.Symbol
		}
		j.got = append(j.got, o)
	}
	var copies []*copy
	open := func() {
		l, p := j.copy()
		copies = append(copies, &copy{l: l, p: p, skew: r.N(200 * time.Millisecond), delay: 100*time.Millisecond + r.N(500*time.Millisecond)})
	}
	open()
	if r.IntN(2) == 0 {
		open()
	}
	quiet, byPrev := r.IntN(4) == 0, r.IntN(2) == 0
	names := []string{""}
	if r.IntN(3) == 0 {
		names = []string{"x", "y", "z"}
	}
	came := map[Order]bool{}
	ids := map[string]int64{}
	for i, name := range names {
		ids[name] = int64(1000 * (i + 1))
	}
	for step := range 1500 {
		time.Sleep(10 * time.Millisecond)
		now := time.Now()
		if p := 3; !quiet && r.IntN(p) == 0 || quiet && r.IntN(300) == 0 {
			name := names[r.IntN(len(names))]
			id := ids[name]
			first := id + 1
			if byPrev {
				first += r.Int64N(5)
			}
			o := Order{First: first, Last: first + r.Int64N(3), Lane: name}
			if byPrev {
				o.Prev = id
			}
			ids[name] = o.Last
			for _, c := range copies {
				at := now.Add(c.skew + c.delay + r.N(20*time.Millisecond))
				if at.Before(c.arrives) {
					at = c.arrives
				}
				c.arrives = at
				c.queue = append(c.queue, message{at: at, order: o})
			}
		}
		for i, c := range copies {
			if (step+17*i)%100 == 0 {
				at := now.Add(c.delay)
				if at.Before(c.arrives) {
					at = c.arrives
				}
				c.arrives = at
				c.queue = append(c.queue, message{at: at, ping: now})
			}
			if r.IntN(400) == 0 { // it falls behind, or comes to itself
				c.delay = 100*time.Millisecond + r.N([]time.Duration{300 * time.Millisecond, 1200 * time.Millisecond}[r.IntN(2)])
			}
			for len(c.queue) > 0 && !c.queue[0].at.After(now) {
				m := c.queue[0]
				c.queue = c.queue[1:]
				if m.ping.IsZero() {
					came[m.order] = true
					j.take(c.l, m.order)
				} else {
					c.p.settle(m.ping)
				}
			}
		}
		if step < 1200 && len(copies) > 0 && r.IntN(300) == 0 {
			i := r.IntN(len(copies))
			j.x.detach(copies[i].l)
			copies = slices.Delete(copies, i, i+1)
			breaks.Add(1)
		}
		if len(copies) < 3 && r.IntN(200) == 0 || step == 1200 && len(copies) == 0 {
			open()
		}
	}
	time.Sleep(patience + time.Second)
	held.Add(j.f.waited.Load())
	j.x.mu.Lock() // a timer has written the last of it
	defer j.x.mu.Unlock()

	// Check what has been given out.
	lasts, gaps := map[string]int64{}, map[string]bool{}
	given, firsts := map[Order]bool{}, map[string]int64{}
	for _, o := range j.got {
		last, ok := lasts[o.Lane]
		if !ok {
			last = -1
			firsts[o.Lane] = o.Last
		}
		gapped := gaps[o.Lane]
		if o.Prev < 0 { // a gap
			told.Add(1)
			if -1-o.Prev != last {
				t.Fatalf("seed %d: a gap after %d, not after %d", seed, -1-o.Prev, last)
			}
			gaps[o.Lane] = true
			continue
		}
		follows := o.First <= last+1
		if byPrev {
			follows = o.Prev == last
		}
		switch {
		case last < 0:
		case o.Last <= last:
			t.Fatalf("seed %d: %d after %d", seed, o.Last, last)
		case follows == gapped:
			t.Fatalf("seed %d: %+v after %d, with a gap: %v", seed, o, last, gapped)
		}
		lasts[o.Lane], gaps[o.Lane] = o.Last, false
		given[o] = true
	}
	for o := range came {
		if first, ok := firsts[o.Lane]; !ok {
			t.Fatalf("seed %d: nothing of %q has been given out", seed, o.Lane)
		} else if o.Last >= first && !given[o] {
			t.Fatalf("seed %d: %+v has come and has not been given out", seed, o)
		}
	}
	for _, name := range names {
		if n := j.x.laneOf(Order{Lane: name}); len(n.held) > 0 || n.tops != nil {
			t.Fatalf("seed %d: %d events are still held", seed, len(n.held))
		}
	}
}
