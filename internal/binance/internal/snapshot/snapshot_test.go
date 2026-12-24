// Copyright 2026 Vasiliy Vdovin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package snapshot

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/dnum"

	"github.com/pequin/exmd/internal/binance/internal/poll"
	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/market"
)

const (
	testWeights = `{"rest": {"time": {"pool": "main", "weight": 1, "service": true}, "depth": {"pool": "main", "weight": 1}}}`
	testLimits  = `{"pools": {"main": {"usage": "none", "fixed": true, "parallel": 3, "windows": [{"kind": "weight", "every": "1m", "limit": 6000, "sliding": true}]}}, "hosts": {"rest": {"tells": {}}}}`
)

func num(t testing.TB, n int) dnum.Decimal {
	d, err := dnum.Parse(fmt.Sprint(n))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func newQueue(t testing.TB) *poll.Queue {
	t.Helper()
	set, err := pool.Open(pool.Config{Weights: []byte(testWeights), Limits: []byte(testLimits), Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	return poll.Open(poll.Config{Set: set, Call: pool.Call{Host: "rest", Name: "depth"}, Log: slog.New(slog.DiscardHandler)})
}

// rig is a Books whose snapshots the test makes up. What is given out is
// written down.
type rig struct {
	*Books
	t     *testing.T
	queue *poll.Queue

	mu    sync.Mutex
	reply func(symbol string, levels int) (*market.Book, error)
	got   []string
}

func newRig(t *testing.T, change func(*Config)) *rig {
	r := &rig{t: t, queue: newQueue(t)}
	cfg := Config{
		Queue: r.queue, Levels: []int{4, 8}, Log: slog.New(slog.DiscardHandler),
		Ask: func(ctx context.Context, symbol string, levels int) (*market.Book, error) {
			time.Sleep(time.Microsecond) // what happens at this moment is written down before
			r.write("ask %s %d", symbol, levels)
			r.mu.Lock()
			reply := r.reply
			r.mu.Unlock()
			select {
			case <-time.After(100 * time.Millisecond):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return reply(symbol, levels)
		},
		Diff: func(d *market.Diff) { r.write("diff %s %d", d.Symbol, d.Last) },
		Gap:  func(g market.Gap) { r.write("gap %s %d %d", g.Symbol, g.After, g.Next) },
		Book: func(b *market.Book, since []market.Diff) {
			var l []int64
			for i := range since {
				l = append(l, since[i].Last)
			}
			r.write("book %s %d %v", b.Symbol, b.Last, l)
		},
	}
	if change != nil {
		change(&cfg)
	}
	r.Books = Open(cfg)
	return r
}

func (r *rig) write(format string, a ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got = append(r.got, fmt.Sprintf(format, a...))
}

// book sets the reply: a book up to a number with so many bids and asks.
func (r *rig) book(last int64, bids, asks int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reply = func(symbol string, levels int) (*market.Book, error) {
		b := &market.Book{Symbol: symbol, Last: last}
		for i := range min(bids, levels) {
			b.Bids = append(b.Bids, market.Level{Price: num(r.t, 100-i), Size: num(r.t, 1)})
		}
		for i := range min(asks, levels) {
			b.Asks = append(b.Asks, market.Level{Price: num(r.t, 101+i), Size: num(r.t, 1)})
		}
		return b, nil
	}
}

// see checks what has been given out since the last time.
func (r *rig) see(what string, want ...string) {
	r.t.Helper()
	synctest.Wait()
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.Equal(r.got, want) {
		r.t.Errorf("%s: %q, want %q", what, r.got, want)
	}
	r.got = nil
}

func (r *rig) diff(prev, first, last int64) {
	r.Diff(&market.Diff{Symbol: "A", Prev: prev, First: first, Last: last})
}

func (r *rig) price(kind market.TradeKind, p int) {
	r.Trade(&market.Trade{Symbol: "A", Kind: kind, Price: num(r.t, p)})
}

func run(t *testing.T, name string, change func(*Config), f func(t *testing.T, r *rig)) {
	t.Run(name, func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t, change)
			defer r.queue.Close()
			f(t, r)
		})
	})
}

func TestBooks(t *testing.T) {
	stream := market.Gap{Symbol: "A", After: -1} // it has begun, or works again
	run(t, "the beginning", nil, func(t *testing.T, r *rig) {
		r.book(10, 2, 2)
		r.Diff(&market.Diff{Symbol: "B"})
		r.Gap(market.Gap{Symbol: "B"})
		r.price(market.Regular, 1)
		r.Add("A", 0, false)
		time.Sleep(time.Hour)
		r.see("before the stream has begun")
		r.Gap(stream)
		time.Sleep(50 * time.Millisecond)
		r.diff(7, 8, 9)
		r.diff(9, 10, 12)
		r.diff(12, 14, 15)
		time.Sleep(time.Second)
		r.see("the changes do not wait", "ask A 4", "diff A 9", "diff A 12", "diff A 15", "book A 10 [12 15]")
		r.diff(15, 16, 17)
		time.Sleep(age - 2*time.Second)
		r.see("on", "diff A 17")
		r.book(17, 2, 2)
		time.Sleep(2 * time.Second)
		r.see("it is old", "ask A 4", "book A 17 []")
	})
	run(t, "a change comes first", nil, func(t *testing.T, r *rig) {
		r.book(10, 2, 2)
		r.Add("A", 0, false)
		r.diff(0, 8, 9)
		time.Sleep(time.Second)
		r.see("it has begun", "diff A 9", "ask A 4", "book A 10 []")
		r.diff(0, 10, 11)
		r.diff(0, 12, 12)
		r.see("Spot goes on by First", "diff A 11", "diff A 12")
		r.book(14, 2, 2)
		r.diff(0, 14, 14)
		time.Sleep(time.Second)
		r.see("and has holes by it", "gap A 12 14", "diff A 14", "ask A 4", "book A 14 []")
	})
	run(t, "a snapshot from before the stream", nil, func(t *testing.T, r *rig) {
		r.book(10, 2, 2)
		r.Add("A", 0, false)
		r.Gap(stream)
		time.Sleep(time.Second)
		r.see("no change yet", "ask A 4", "book A 10 []")
		r.book(20, 2, 2)
		r.diff(12, 13, 20)
		time.Sleep(time.Second)
		r.see("the first one does not follow", "gap A 10 13", "diff A 20", "ask A 4", "book A 20 []")
	})
	run(t, "an old snapshot", nil, func(t *testing.T, r *rig) {
		r.Add("A", 0, false)
		r.diff(9, 10, 20)
		r.book(19, 2, 2)
		time.Sleep(time.Second)
		r.see("nothing has changed since, and yet it is refused", "diff A 20", "ask A 4")
		r.book(20, 2, 2)
		time.Sleep(3 * time.Second)
		r.see("asked again", "ask A 4", "book A 20 []")
	})
	run(t, "an old snapshot, in the lead", func(c *Config) { c.Lead = time.Second }, func(t *testing.T, r *rig) {
		r.Add("A", 0, false)
		r.diff(9, 10, 20)
		r.book(21, 2, 2)
		time.Sleep(500 * time.Millisecond)
		r.see("the changes are being kept", "diff A 20")
		r.diff(20, 21, 21)
		r.diff(21, 22, 22)
		time.Sleep(time.Second)
		r.see("", "diff A 21", "diff A 22", "ask A 4", "book A 21 [22]")
	})
	run(t, "a hole while a request is on its way", nil, func(t *testing.T, r *rig) {
		r.Add("A", 0, false)
		r.diff(9, 10, 20)
		r.book(25, 2, 2)
		time.Sleep(50 * time.Millisecond)
		r.diff(25, 26, 30)
		time.Sleep(time.Second)
		r.see("the snapshot closes it", "diff A 20", "ask A 4", "gap A 20 26", "diff A 30", "book A 25 [30]")
		r.diff(35, 36, 40)
		time.Sleep(50 * time.Millisecond)
		r.diff(45, 46, 50)
		time.Sleep(time.Second)
		r.see("the snapshot is from before", "gap A 30 36", "diff A 40", "ask A 4", "gap A 40 46", "diff A 50")
		r.book(50, 2, 2)
		time.Sleep(3 * time.Second)
		r.see("later it is not", "ask A 4", "book A 50 []")
		r.book(60, 2, 2)
		r.price(market.Regular, 1)
		r.Gap(stream)
		time.Sleep(time.Second)
		r.diff(50, 51, 52)
		r.diff(58, 59, 65)
		r.see("a hole within the snapshot is none", "gap A 50 0", "ask A 4", "book A 60 []", "diff A 52", "diff A 65")
	})
	run(t, "the stream breaks", nil, func(t *testing.T, r *rig) {
		r.book(20, 2, 2)
		r.Add("A", 0, false)
		r.Gap(stream)
		r.diff(9, 10, 20)
		time.Sleep(time.Second)
		r.see("", "diff A 20", "ask A 4", "book A 20 []")
		r.Gap(stream)
		time.Sleep(50 * time.Millisecond)
		r.see("nobody knows what is missing", "gap A 20 0", "ask A 4")
		r.Gap(stream)
		time.Sleep(time.Second)
		r.see("once more, during the request", "gap A 20 0", "ask A 4", "book A 20 []")
		r.Gap(stream)
		r.book(30, 2, 2)
		r.diff(25, 26, 30)
		r.diff(35, 36, 40)
		r.see("one hole is told once", "gap A 20 0", "diff A 30", "gap A 30 36", "diff A 40")
		r.book(40, 2, 2)
		time.Sleep(5 * time.Second)
		r.mu.Lock()
		r.got = nil
		r.mu.Unlock()
		r.Gap(market.Gap{Symbol: "A", After: 20, Next: 30})
		time.Sleep(time.Second)
		r.see("the change itself will tell")
		r.Gap(market.Gap{Symbol: "A", After: 40, Next: 3})
		r.book(5, 2, 2)
		r.diff(2, 3, 5)
		time.Sleep(time.Second)
		r.see("numbers start anew", "gap A 40 3", "diff A 5", "ask A 4", "book A 5 []")
	})
	run(t, "a new option", nil, func(t *testing.T, r *rig) {
		r.Add("A", 0, true)
		r.Gap(stream)
		time.Sleep(time.Hour)
		r.see("it is not traded yet")
		r.diff(-1, 5, 5)
		r.diff(5, 6, 7)
		r.Ready("A")
		time.Sleep(time.Hour)
		r.see("its book begins empty", "book A 0 []", "diff A 5", "diff A 7")
		r.book(7, 2, 2)
		time.Sleep(age)
		r.see("later it is like the others", "ask A 4", "book A 7 []")
	})
	run(t, "a new option, and the first change comes first", nil, func(t *testing.T, r *rig) {
		r.Add("A", 0, true)
		r.diff(-1, 5, 5)
		r.Gap(market.Gap{Symbol: "B"})
		time.Sleep(time.Hour)
		r.see("no request", "book A 0 []", "diff A 5")
	})
	run(t, "a new option without orders", nil, func(t *testing.T, r *rig) {
		r.book(0, 0, 0)
		r.Add("A", 0, true)
		r.Ready("A")
		time.Sleep(time.Second)
		r.see("the stream has not begun")
		r.Gap(stream)
		time.Sleep(time.Second)
		r.see("it has", "ask A 4", "book A 0 []")
		r.diff(-1, 5, 5)
		r.see("the first order", "book A 0 []", "diff A 5")
	})
	run(t, "an option that somebody has traded before", nil, func(t *testing.T, r *rig) {
		r.book(7, 2, 2)
		r.Add("A", 0, true)
		r.Gap(stream)
		r.diff(5, 6, 7)
		time.Sleep(time.Second)
		r.see("", "diff A 7", "ask A 4", "book A 7 []")
	})
	run(t, "levels", nil, func(t *testing.T, r *rig) {
		r.book(10, 20, 2)
		r.Add("A", 0, false)
		r.Gap(stream)
		time.Sleep(time.Second)
		r.see("there are more", "ask A 4", "book A 10 []", "ask A 8", "book A 10 []")
		time.Sleep(age)
		r.see("it is remembered", "ask A 8", "book A 10 []")
		r.Gap(stream)
		time.Sleep(time.Second)
		r.see("in a hurry", "gap A 10 0", "ask A 4", "book A 10 []", "ask A 8", "book A 10 []")
		r.book(10, 5, 2)
		time.Sleep(2 * age)
		r.see("fewer, but not few", "ask A 8", "book A 10 []", "ask A 8", "book A 10 []")
		r.book(10, 3, 2)
		time.Sleep(2 * age)
		r.see("few", "ask A 8", "book A 10 []", "ask A 4", "book A 10 []")
	})
	run(t, "the price", func(c *Config) { c.Levels = []int{11} }, func(t *testing.T, r *rig) {
		r.book(10, 20, 5) // bids 100 to 90, asks 101 to 105 and that is all
		r.Add("A", 0, false)
		r.Gap(stream)
		time.Sleep(time.Second)
		r.see("", "ask A 11", "book A 10 []")
		r.price(market.Regular, 95)
		r.price(market.Insurance, 50)
		r.price(market.None, 0)
		r.price(market.Regular, 1000)
		time.Sleep(time.Second)
		r.see("not half of the way, or on the side that is complete")
		r.price(market.Retail, 94)
		r.price(market.Regular, 93)
		time.Sleep(time.Second)
		r.see("half of the way", "ask A 11", "book A 10 []")
		r.book(10, 5, 11) // asks 101 to 111
		time.Sleep(age)
		r.see("", "ask A 11", "book A 10 []")
		r.price(market.Regular, 1)
		r.price(market.Regular, 106)
		time.Sleep(time.Second)
		r.see("nor here")
		r.price(market.Regular, 107)
		time.Sleep(time.Second)
		r.see("upwards", "ask A 11", "book A 10 []")
	})
	run(t, "two streams", nil, func(t *testing.T, r *rig) {
		if r.Missing("A", 9) {
			t.Error("a symbol that is not there")
		}
		r.book(20, 2, 2)
		r.Add("A", 0, false)
		if r.Missing("A", 9) {
			t.Error("nothing is known yet")
		}
		r.diff(15, 16, 20)
		if r.Missing("A", 20) || !r.Missing("A", 21) {
			t.Error("20 has come, and 21 has not")
		}
		time.Sleep(time.Second)
		r.diff(10, 11, 20)
		r.diff(20, 21, 25)
		r.diff(20, 21, 22)
		r.diff(22, 23, 24)
		r.diff(20, 21, 30)
		r.diff(25, 26, 28)
		r.diff(28, 29, 31)
		r.see("only what is newer", "diff A 20", "ask A 4", "book A 20 []", "diff A 25", "diff A 30", "diff A 31")
	})
	run(t, "an error", nil, func(t *testing.T, r *rig) {
		fail := func(string, int) (*market.Book, error) { return nil, errors.New("no") }
		r.mu.Lock()
		r.reply = fail
		r.mu.Unlock()
		r.Add("A", 0, false)
		r.diff(9, 10, 20)
		time.Sleep(time.Second)
		r.see("", "diff A 20", "ask A 4")
		n := r.Books.book("A")
		n.mu.Lock()
		if n.keep || n.since != nil {
			t.Error("changes are kept for nothing")
		}
		n.mu.Unlock()
		r.book(20, 2, 2)
		time.Sleep(3 * time.Second)
		r.see("asked again", "ask A 4", "book A 20 []")
	})
	run(t, "removed", nil, func(t *testing.T, r *rig) {
		r.book(20, 2, 2)
		r.Add("A", 0, false)
		r.diff(9, 10, 20)
		time.Sleep(50 * time.Millisecond)
		r.Remove("A")
		r.Remove("B")
		r.Ready("B")
		r.diff(20, 21, 21)
		r.Gap(stream)
		r.price(market.Regular, 1)
		time.Sleep(time.Hour)
		r.see("nothing more", "diff A 20", "ask A 4")
		r.Add("A", 0, false)
		r.Gap(stream)
		time.Sleep(time.Second)
		r.see("back", "gap A 20 0", "ask A 4", "book A 20 []")
		r.Remove("A")
		r.Add("A", 0, false)
		r.book(7, 2, 2)
		r.Gap(stream)
		r.diff(4, 5, 5)
		r.diff(5, 6, 6)
		time.Sleep(time.Second)
		r.see("back with new numbers", "gap A 20 0", "diff A 5", "diff A 6", "ask A 4", "book A 7 []")
		r.Remove("A")
		r.Add("A", 0, false)
		r.diff(10, 11, 12)
		r.see("a change comes first", "gap A 7 0", "diff A 12")
		r.Forget("A")
		r.Add("A", 0, false)
		r.book(20, 2, 2)
		r.Gap(stream)
		time.Sleep(time.Second)
		r.mu.Lock()
		if slices.Contains(r.got, "gap A 12 0") {
			t.Errorf("forgotten, and yet: %q", r.got)
		}
		r.mu.Unlock()
	})
	run(t, "the exchange has lost a book", func(c *Config) { c.Blank = true }, func(t *testing.T, r *rig) {
		r.book(0, 0, 0)
		r.Add("A", 0, false)
		r.diff(9, 10, 20)
		time.Sleep(10 * time.Second)
		r.see("believed after three times", "diff A 20", "ask A 4", "ask A 4", "ask A 4", "book A 20 []")
		r.Gap(stream)
		time.Sleep(3 * time.Second)
		r.book(5, 2, 2)
		time.Sleep(2 * time.Second)
		r.book(0, 0, 0)
		time.Sleep(2 * time.Second)
		r.see("three times in a row", "gap A 20 0", "ask A 4", "ask A 4", "ask A 4", "ask A 4")
		time.Sleep(20 * time.Second)
		r.mu.Lock()
		r.got = nil
		r.mu.Unlock()
		r.book(5, 2, 2)
		r.Gap(stream)
		time.Sleep(time.Hour)
		r.mu.Lock()
		defer r.mu.Unlock()
		if n := len(r.got); n < 55 || n > 70 {
			t.Errorf("%d requests in an hour for a snapshot that is always too old", n)
		}
	})
}

// TestOrder: who goes first when all come at once.
func TestOrder(t *testing.T) {
	run(t, "", func(c *Config) { c.Levels = []int{4} }, func(t *testing.T, r *rig) {
		r.book(10, 4, 4) // bids 100 to 97
		for i, s := range []string{"old", "older", "far", "further", "hole", "older hole"} {
			r.Add(s, int64(i), false)
			r.Books.Gap(market.Gap{Symbol: s, After: -1})
			time.Sleep(time.Second)
		}
		time.Sleep(age - 10*time.Second)
		r.mu.Lock()
		r.got = nil
		r.mu.Unlock()
		block := make(chan struct{})
		r.mu.Lock()
		quick := r.reply
		r.reply = func(symbol string, levels int) (*market.Book, error) { <-block; return quick(symbol, levels) }
		r.mu.Unlock()
		for i := range 3 { // as many as go at a time
			r.Add(fmt.Sprint("first ", i), 0, false)
			r.Books.Gap(market.Gap{Symbol: fmt.Sprint("first ", i), After: -1})
		}
		time.Sleep(15 * time.Second) // the old ones are due
		r.Books.Trade(&market.Trade{Symbol: "far", Price: num(t, 90)})
		time.Sleep(time.Millisecond)
		r.Books.Trade(&market.Trade{Symbol: "further", Price: num(t, 90)})
		for i, s := range []string{"new", "new and busy"} {
			r.Add(s, int64(i), false)
			r.Books.Gap(market.Gap{Symbol: s, After: -1})
		}
		r.Books.Gap(market.Gap{Symbol: "older hole", After: -1})
		time.Sleep(time.Millisecond)
		r.Books.Gap(market.Gap{Symbol: "hole", After: -1})
		time.Sleep(time.Second)
		close(block)
		time.Sleep(10 * time.Second)
		r.mu.Lock()
		defer r.mu.Unlock()
		var order []string
		for _, s := range r.got {
			if s, ok := strings.CutPrefix(s, "ask "); ok && !strings.HasPrefix(s, "first") {
				order = append(order, strings.TrimSuffix(s, " 4"))
			}
		}
		if want := []string{"older hole", "hole", "new and busy", "new", "far", "further", "old", "older"}; !near(order, want) {
			t.Errorf("%q, want %q", order, want)
		}
	})
}

// TestHurry: only a symbol without a book is in a hurry.
func TestHurry(t *testing.T) {
	for why, want := range map[reason]bool{none: false, hole: true, begin: true, deeper: false, reached: false, old: false} {
		n := &book{}
		n.plan.why, n.plan.at = why, time.Now()
		if got := n.next().Hurry; got != want {
			t.Errorf("reason %d: %v", why, got)
		}
	}
}

// TestCut: all streams break at once, and the busiest symbols go first.
func TestCut(t *testing.T) {
	run(t, "", nil, func(t *testing.T, r *rig) {
		r.book(10, 2, 2)
		names := []string{"1", "2", "3", "4", "5", "6"}
		for i, s := range names {
			r.Add(s, int64(i), false)
			r.Books.Gap(market.Gap{Symbol: s, After: -1})
		}
		time.Sleep(time.Minute - time.Duration(time.Now().UnixNano()%int64(time.Minute)))
		r.mu.Lock()
		r.got = nil
		block := make(chan struct{})
		quick := r.reply
		r.reply = func(symbol string, levels int) (*market.Book, error) { <-block; return quick(symbol, levels) }
		r.mu.Unlock()
		for i := range 3 { // as many as go at a time
			r.Add(fmt.Sprint("first ", i), 0, false)
			r.Books.Gap(market.Gap{Symbol: fmt.Sprint("first ", i), After: -1})
		}
		time.Sleep(time.Second)
		for _, s := range names {
			r.Books.Gap(market.Gap{Symbol: s, After: -1})
			time.Sleep(time.Millisecond)
		}
		close(block)
		time.Sleep(10 * time.Second)
		r.mu.Lock()
		defer r.mu.Unlock()
		var order []string
		for _, s := range r.got {
			if s, ok := strings.CutPrefix(s, "ask "); ok && !strings.HasPrefix(s, "first") {
				order = append(order, strings.TrimSuffix(s, " 4"))
			}
		}
		if want := []string{"6", "5", "4", "3", "2", "1"}; !near(order, want) {
			t.Errorf("%q, want %q", order, want)
		}
	})
}

// near reports whether the order is this one, but that those that go at the same
// moment may write themselves down in any order.
func near(order, want []string) bool {
	if len(order) != len(want) {
		return false
	}
	for i := 0; i < len(want); i += 3 {
		a, b := slices.Clone(order[i:min(i+3, len(want))]), slices.Clone(want[i:min(i+3, len(want))])
		slices.Sort(a)
		slices.Sort(b)
		if !slices.Equal(a, b) {
			return false
		}
	}
	return true
}

// TestModel: an exchange changes a book all the time, its servers are late or
// early, changes get lost, and the stream breaks. Whoever goes by the rule, a
// snapshot, the changes given with it, then those to come, always has the right
// book, or knows that he does not.
func TestModel(t *testing.T) {
	seeds := uint64(150)
	if testing.Short() {
		seeds = 20
	}
	for seed := range seeds {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) { model(t, seed) })
		})
	}
}

type side map[dnum.Decimal]dnum.Decimal

func (s side) apply(l []market.Level) {
	for _, x := range l {
		if x.Size.Sign() == 0 {
			delete(s, x.Price)
		} else {
			s[x.Price] = x.Size
		}
	}
}

func model(t *testing.T, seed uint64) {
	r := rand.New(rand.NewPCG(seed, 5))
	spot := seed%2 == 0 // numbers go on by First, else by Prev and with holes
	var numbers [50]dnum.Decimal
	for i := range numbers {
		numbers[i] = num(t, i)
	}
	type state struct {
		last int64
		bids side
		at   time.Time
	}
	var mu sync.Mutex
	past := []state{{100, side{}, time.Now()}} // of the exchange
	truth := func(last int64) (side, bool) {
		mu.Lock()
		defer mu.Unlock()
		i, ok := slices.BinarySearchFunc(past, last, func(s state, n int64) int { return cmp.Compare(s.last, n) })
		if !ok {
			return nil, false
		}
		return past[i].bids, true
	}
	ok := func(chance int) bool { mu.Lock(); defer mu.Unlock(); return r.IntN(chance) == 0 }

	// The one who keeps a book.
	var live struct {
		sync.Mutex
		good   bool
		last   int64
		bids   side
		shots  int
		checks int
	}
	change := func(d *market.Diff) {
		if d.Last <= live.last {
			return
		}
		if !follows(d, live.last) {
			t.Errorf("%d after %d, and no Gap", d.First, live.last)
		}
		live.bids.apply(d.Bids)
		live.last = d.Last
	}
	check := func(what string) {
		if want, ok := truth(live.last); ok {
			live.checks++
			if !maps.Equal(want, live.bids) {
				t.Errorf("%s: at %d %v, want %v", what, live.last, live.bids, want)
			}
		}
	}
	q := newQueue(t)
	defer q.Close()
	asked := 0
	b := Open(Config{
		Queue: q, Levels: []int{100}, Log: slog.New(slog.DiscardHandler),
		Ask: func(_ context.Context, symbol string, levels int) (*market.Book, error) {
			mu.Lock()
			asked++
			late := time.Duration(0) // the server is behind
			if r.IntN(3) == 0 {
				late = time.Duration(r.IntN(1500)) * time.Millisecond
			}
			took := time.Duration(r.IntN(400)) * time.Millisecond
			fails := r.IntN(10) == 0
			mu.Unlock()
			time.Sleep(took / 2)
			mu.Lock()
			i := len(past) - 1
			for i > 0 && past[i].at.After(time.Now().Add(-late)) {
				i--
			}
			s := past[i]
			mu.Unlock()
			time.Sleep(took / 2)
			if fails {
				return nil, errors.New("no reply")
			}
			b := &market.Book{Symbol: symbol, Last: s.last}
			for p, n := range s.bids {
				b.Bids = append(b.Bids, market.Level{Price: p, Size: n})
			}
			return b, nil
		},
		Diff: func(d *market.Diff) {
			live.Lock()
			defer live.Unlock()
			if live.good {
				change(d)
				check("a change")
			}
		},
		Gap: func(market.Gap) { live.Lock(); defer live.Unlock(); live.good = false },
		Book: func(b *market.Book, since []market.Diff) {
			live.Lock()
			defer live.Unlock()
			if live.good && b.Last < live.last && len(since) == 0 {
				t.Errorf("back from %d to %d", live.last, b.Last)
			}
			live.good, live.last, live.bids, live.shots = true, b.Last, side{}, live.shots+1
			live.bids.apply(b.Bids)
			for i := range since {
				change(&since[i])
			}
			check("a snapshot")
		},
	})
	b.Add("A", 0, false)

	wire := make(chan func(), 10000) // what comes, in order and some time later
	var stream sync.WaitGroup
	stream.Go(func() {
		for f := range wire {
			f()
		}
	})
	send := func(f func()) {
		at := time.Now().Add(100 * time.Millisecond)
		wire <- func() { time.Sleep(time.Until(at)); f() }
	}
	send(func() { b.Gap(market.Gap{Symbol: "A", After: -1}) })
	broken := time.Time{}
	step := func(calm bool) {
		pause := time.Duration(0)
		mu.Lock()
		if !calm && r.IntN(200) == 0 {
			pause = time.Duration(r.IntN(20)) * time.Second // a quiet time
		}
		mu.Unlock()
		time.Sleep(50*time.Millisecond + pause)
		mu.Lock()
		s := past[len(past)-1]
		d := &market.Diff{Symbol: "A", First: s.last + 1, Prev: s.last}
		if spot {
			d.Prev = 0
		} else {
			d.First += int64(r.IntN(3))
		}
		next := state{d.First + int64(r.IntN(4)), maps.Clone(s.bids), time.Now()}
		d.Last = next.last
		for range 1 + r.IntN(3) {
			d.Bids = append(d.Bids, market.Level{Price: numbers[1+r.IntN(20)], Size: numbers[r.IntN(4)]})
		}
		next.bids.apply(d.Bids)
		past = append(past, next)
		mu.Unlock()
		switch {
		case !broken.IsZero() && (calm || time.Now().After(broken)):
			broken = time.Time{}
			send(func() { b.Gap(market.Gap{Symbol: "A", After: -1}) })
		case !broken.IsZero():
			return
		case !calm && ok(300):
			broken = time.Now().Add(3 * time.Second)
			return
		case !calm && ok(100):
			return // lost
		}
		send(func() { b.Diff(d); clear(d.Bids) })
	}
	for range 3000 {
		step(false)
	}
	for range 400 { // 20 seconds
		step(true)
	}
	close(wire)
	stream.Wait()
	live.Lock()
	defer live.Unlock()
	if !live.good || live.checks < 1000 {
		t.Errorf("the book is good: %v, checked %d times", live.good, live.checks)
	}
	if live.shots < 5 || asked > 300 {
		t.Errorf("%d snapshots of %d requests", live.shots, asked)
	}
}
